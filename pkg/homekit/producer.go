package homekit

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
)

// Deprecated: rename to Producer
type Client struct {
	core.Connection

	hap  *hap.Client
	srtp *srtp.Server

	videoConfig camera.SupportedVideoStreamConfiguration
	audioConfig camera.SupportedAudioStreamConfiguration

	videoSession *srtp.Session
	audioSession *srtp.Session

	stream *camera.Stream

	backchannelMu      sync.Mutex                  // protects all backchannel fields
	backchannelReady   bool                        // audioSession can be used, set by Start
	backchannelStopped bool                        // set by Stop
	backchannelCodec   *core.Codec                 // codec of the backchannel track (for deferred start)
	backchannelTrack   *core.Receiver              // backchannel track (for deferred start)
	backchannelSender  *core.Sender                // sender of the current mic
	backchannel        *backchannelPipeline        // ffmpeg Opus→AAC-ELD transcoder
	probeEncoder       func() (*eldEncoder, error) // replaced in tests
	sequencer          *rtpSequencer               // numbers all packets to audioSession

	forwardAudio *forwardAudioPipeline // ffmpeg ELD→Opus transcoder (camera mic → browser)

	// audioMu protects lazy audio handler setup. Start() may run before any
	// audio consumer connects (e.g. Frigate video-only). When a WebRTC consumer
	// connects later, the audio track is set and the forward pipeline started.
	audioMu      sync.Mutex
	audioTrack   *core.Receiver
	audioHandler core.HandlerFunc // current passthrough handler (for ELD consumers)

	MaxWidth  int `json:"-"`
	MaxHeight int `json:"-"`
	Bitrate   int `json:"-"` // in bits/s
}

func Dial(rawURL string, server *srtp.Server) (*Client, error) {
	conn, err := hap.Dial(rawURL)
	if err != nil {
		return nil, err
	}

	client := &Client{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "homekit",
			Protocol:   "udp",
			RemoteAddr: conn.Conn.RemoteAddr().String(),
			Source:     rawURL,
			Transport:  conn,
		},
		hap:  conn,
		srtp: server,

		probeEncoder: probeELDEncoder,
	}

	return client, nil
}

func (c *Client) Conn() net.Conn {
	return c.hap.Conn
}

func (c *Client) GetMedias() []*core.Media {
	if c.Medias != nil {
		return c.Medias
	}

	acc, err := c.hap.GetFirstAccessory()
	if err != nil {
		return nil
	}

	char := acc.GetCharacter(camera.TypeSupportedVideoStreamConfiguration)
	if char == nil {
		return nil
	}
	if err = char.ReadTLV8(&c.videoConfig); err != nil {
		return nil
	}

	char = acc.GetCharacter(camera.TypeSupportedAudioStreamConfiguration)
	if char == nil {
		return nil
	}
	if err = char.ReadTLV8(&c.audioConfig); err != nil {
		return nil
	}

	c.SDP = fmt.Sprintf("%+v\n%+v", c.videoConfig, c.audioConfig)

	// Recvonly audio: camera's native codecs (ELD) plus Opus for transcoded output.
	// If a consumer only speaks Opus (e.g. WebRTC), we transcode ELD→Opus in Start().
	recvAudio := audioToMedia(c.audioConfig.Codecs, core.DirectionRecvonly)
	recvAudio.Codecs = append(recvAudio.Codecs, &core.Codec{
		Name:      core.CodecOpus,
		ClockRate: 48000,
		Channels:  2,
	})

	c.Medias = []*core.Media{
		videoToMedia(c.videoConfig.Codecs),
		recvAudio,
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs: []*core.Codec{
				{
					Name:        core.CodecJPEG,
					ClockRate:   90000,
					PayloadType: core.PayloadTypeRAW,
				},
			},
		},
	}

	// If the camera has a Speaker service, advertise sendonly audio media
	// so that backchannel audio (e.g. from WebRTC mic) can be routed to
	// the camera's speaker via the existing SRTP session.
	// We advertise both the camera's native codec (AAC-ELD) and Opus,
	// since the ffmpeg transcoding pipeline in startBackchannel() can
	// convert Opus → AAC-ELD. This allows WebRTC consumers (which
	// typically send Opus) to match the backchannel media.
	if acc.GetService(camera.TypeSpeaker) != nil {
		backchannel := audioToMedia(c.audioConfig.Codecs, core.DirectionSendonly)
		backchannel.Codecs = append(backchannel.Codecs, &core.Codec{
			Name:      core.CodecOpus,
			ClockRate: 48000,
			Channels:  2,
		})
		c.Medias = append(c.Medias, backchannel)
	}

	return c.Medias
}

func (c *Client) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	if media.Direction != core.DirectionSendonly {
		return errors.New("homekit: AddTrack only for sendonly (backchannel)")
	}

	c.backchannelMu.Lock()
	defer c.backchannelMu.Unlock()

	if c.backchannelStopped {
		return errors.New("homekit: AddTrack after stop")
	}

	c.backchannelCodec = codec
	c.backchannelTrack = track

	// If Start() already ran, start backchannel immediately.
	// This handles the case where a mic consumer (e.g. WebRTC) connects after
	// a non-mic consumer (e.g. MSE) already triggered Start().
	if c.backchannelReady {
		if err := c.startBackchannel(); err != nil {
			return fmt.Errorf("homekit: late backchannel start: %w", err)
		}
	}

	return nil
}

// unmuteSpeaker sets the Speaker service's Mute characteristic to false.
// HomeKit cameras may default to muted; without this the camera ignores
// incoming audio even though SRTP packets are delivered correctly.
func (c *Client) unmuteSpeaker() {
	acc, err := c.hap.GetFirstAccessory()
	if err != nil {
		log.Printf("[homekit] unmute: failed to get accessory: %v", err)
		return
	}

	speaker := acc.GetService("113") // TypeSpeaker
	if speaker == nil {
		log.Printf("[homekit] unmute: no speaker service")
		return
	}

	muteChar := speaker.GetCharacter("11A") // Mute
	if muteChar == nil {
		log.Printf("[homekit] unmute: no mute characteristic")
		return
	}

	muteChar.Value = false
	if err := c.hap.PutCharacters(muteChar); err != nil {
		log.Printf("[homekit] unmute: failed to set mute=false: %v", err)
		return
	}
	log.Printf("[homekit] unmuted speaker (IID=%d)", muteChar.IID)

	// Also try setting volume if available
	volChar := speaker.GetCharacter("119") // Volume
	if volChar != nil {
		volChar.Value = 100
		if err := c.hap.PutCharacters(volChar); err != nil {
			log.Printf("[homekit] volume: failed to set: %v", err)
		} else {
			log.Printf("[homekit] set speaker volume to 100 (IID=%d)", volChar.IID)
		}
	}
}

// startDeferredBackchannel is called when audioSession can be used. It starts
// the backchannel if a track was registered via AddTrack before.
func (c *Client) startDeferredBackchannel() {
	c.backchannelMu.Lock()
	defer c.backchannelMu.Unlock()

	c.backchannelReady = !c.backchannelStopped
	if c.backchannelReady && c.backchannelTrack != nil {
		if err := c.startBackchannel(); err != nil {
			// Backchannel failure is non-fatal — video/audio reception still works
			log.Printf("[homekit] backchannel failed: %v", err)
		}
	}
}

// startBackchannel wires up the backchannel audio pipeline after the SRTP
// session has been established. It replaces the previous mic, the newest wins.
// Must be called with backchannelMu held.
func (c *Client) startBackchannel() error {
	codec := c.backchannelCodec
	track := c.backchannelTrack
	direct := codec.Name == core.CodecELD || codec.Name == core.CodecAAC

	var encoder *eldEncoder
	if !direct {
		var err error
		if encoder, err = c.probeEncoder(); err != nil {
			return fmt.Errorf("homekit: backchannel: %w", err)
		}
	}

	c.unmuteSpeaker()
	c.stopBackchannel()

	media := &core.Media{
		Kind:      core.KindAudio,
		Direction: core.DirectionSendonly,
		Codecs:    []*core.Codec{codec},
	}

	sender := core.NewSender(media, track.Codec)

	// The camera only speaks AAC-ELD. If the incoming track is already AAC-ELD,
	// we can forward directly. Otherwise we need ffmpeg transcoding (typically
	// Opus from WebRTC → AAC-ELD for the camera).
	if direct {
		sequencer := c.backchannelSequencer(480)
		sender.Handler = func(packet *rtp.Packet) {
			clone := *packet
			clone.SequenceNumber, clone.Timestamp = sequencer.Next(time.Now())
			c.writeBackchannel(&clone)
		}
	} else {
		pipeline, err := startBackchannelPipeline(
			encoder, c.audioSampleRate(), defaultBackchannelTiming,
			c.backchannelSequencer(encoder.step()), c.writeBackchannel,
		)
		if err != nil {
			return fmt.Errorf("homekit: %w", err)
		}
		c.backchannel = pipeline
		sender.Handler = pipeline.WriteRTP
	}

	sender.HandleRTP(track)
	c.backchannelSender = sender
	c.Senders = append(c.Senders, sender)
	return nil
}

// stopBackchannel detaches the current mic and returns after its last packet
// was sent, so the next one can use the same session and sequencer.
// Must be called with backchannelMu held.
func (c *Client) stopBackchannel() {
	if sender := c.backchannelSender; sender != nil {
		sender.Close()
		sender.Wait()
		// new slice, the old one can be in use by the API
		var senders []*core.Sender
		for _, s := range c.Senders {
			if s != sender {
				senders = append(senders, s)
			}
		}
		c.Senders = senders
		c.backchannelSender = nil
	}
	if c.backchannel != nil {
		c.backchannel.Close()
		c.backchannel = nil
	}
}

func (c *Client) writeBackchannel(packet *rtp.Packet) {
	if n, err := c.audioSession.WriteRTP(packet); err == nil {
		c.Send += n
	}
}

// backchannelSequencer returns the only sequencer of the audio session.
func (c *Client) backchannelSequencer(step uint32) *rtpSequencer {
	if c.sequencer == nil {
		c.sequencer = newRTPSequencer(step, c.audioSampleRate())
	}
	return c.sequencer
}

// audioSampleRate returns the rate that Start negotiates with the camera.
func (c *Client) audioSampleRate() uint32 {
	if len(c.audioConfig.Codecs) > 0 && len(c.audioConfig.Codecs[0].CodecParams) > 0 && len(c.audioConfig.Codecs[0].CodecParams[0].SampleRate) > 0 {
		srIdx := int(c.audioConfig.Codecs[0].CodecParams[0].SampleRate[0])
		if srIdx < len(audioSampleRates) {
			return audioSampleRates[srIdx]
		}
	}
	return 16000
}

// startForwardAudio sets up the ELD→Opus transcoding pipeline and wires
// the audio session handler. Must be called with audioMu held.
func (c *Client) startForwardAudio() {
	if c.audioTrack == nil || c.audioSession == nil {
		return
	}
	if c.forwardAudio != nil {
		return // already started
	}

	// Build ASC from camera's audio config for the ffmpeg decoder
	configHex := ""
	if len(c.audioConfig.Codecs) > 0 && len(c.audioConfig.Codecs[0].CodecParams) > 0 && len(c.audioConfig.Codecs[0].CodecParams[0].SampleRate) > 0 {
		param := c.audioConfig.Codecs[0].CodecParams[0]
		srIdx := int(param.SampleRate[0])
		if srIdx < len(audioSampleRates) {
			asc := aac.EncodeConfig(aac.TypeAACELD, audioSampleRates[srIdx], param.Channels, true)
			configHex = hex.EncodeToString(asc)
		}
	}

	fwd, err := startForwardAudioPipeline(c.audioTrack, &c.Recv, configHex)
	if err != nil {
		log.Printf("[homekit] forward audio failed: %v", err)
		return
	}
	c.forwardAudio = fwd
	c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
		fwd.WriteELDPacket(packet)
		c.Recv += len(packet.Payload)
	}
	log.Printf("[homekit] forward audio pipeline started (ELD→Opus)")
}

// SetAudioTrack is called when a new consumer wants audio. If the forward
// audio pipeline isn't running yet (because Start() ran with no audio
// consumer), this starts it. For ELD passthrough consumers, it sets the
// handler to write directly to the track.
func (c *Client) SetAudioTrack(track *core.Receiver) {
	c.audioMu.Lock()
	defer c.audioMu.Unlock()

	c.audioTrack = track

	if track.Codec.Name == core.CodecOpus {
		// Consumer wants Opus — start ELD→Opus transcoding if not already running
		c.startForwardAudio()
	} else {
		// Consumer natively supports ELD — set passthrough handler
		c.audioHandler = func(packet *rtp.Packet) {
			track.WriteRTP(packet)
			c.Recv += len(packet.Payload)
		}
		c.audioSession.OnReadRTP = timekeeper(c.audioHandler)
		log.Printf("[homekit] audio passthrough started (ELD direct)")
	}
}

// GetTrack overrides core.Connection.GetTrack to lazily start the forward
// audio pipeline when a consumer requests an audio track. This handles the
// case where Start() ran with a video-only consumer (e.g. Frigate) and the
// audio handler was never set. When a WebRTC consumer later requests audio,
// this triggers the ELD→Opus transcoding pipeline.
func (c *Client) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	track, err := c.Connection.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}
	if media.Kind == core.KindAudio && media.Direction == core.DirectionRecvonly {
		c.SetAudioTrack(track)
	}
	return track, nil
}

func (c *Client) Start() error {
	if c.Receivers == nil {
		return errors.New("producer without tracks")
	}

	if c.Receivers[0].Codec.Name == core.CodecJPEG {
		return c.startMJPEG()
	}

	videoTrack := c.trackByKind(core.KindVideo)
	videoCodec := trackToVideo(videoTrack, &c.videoConfig.Codecs[0], c.MaxWidth, c.MaxHeight)

	audioTrack := c.trackByKind(core.KindAudio)
	// Always negotiate camera's native ELD codec, regardless of consumer codec.
	// If the consumer wants Opus, we transcode ELD→Opus via ffmpeg below.
	audioCodec := trackToAudio(nil, &c.audioConfig.Codecs[0])

	c.videoSession = &srtp.Session{Local: c.srtpEndpoint()}
	c.audioSession = &srtp.Session{Local: c.srtpEndpoint()}

	var err error
	c.stream, err = camera.NewStream(c.hap, videoCodec, audioCodec, c.videoSession, c.audioSession, c.Bitrate)
	if err != nil {
		return err
	}

	c.srtp.AddSession(c.videoSession)
	c.srtp.AddSession(c.audioSession)

	// Store PayloadType and RTCPInterval so that WriteRTP (backchannel)
	// uses the correct values when sending audio to the camera.
	c.videoSession.PayloadType = videoCodec.RTPParams[0].PayloadType
	c.videoSession.RTCPInterval = toDuration(videoCodec.RTPParams[0].RTCPInterval)
	c.audioSession.PayloadType = audioCodec.RTPParams[0].PayloadType
	c.audioSession.RTCPInterval = toDuration(audioCodec.RTPParams[0].RTCPInterval)

	c.startDeferredBackchannel()

	deadline := time.NewTimer(core.ConnDeadline)

	// Set up video handler
	if videoTrack != nil {
		c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(core.ConnDeadline)
			videoTrack.WriteRTP(packet)
			c.Recv += len(packet.Payload)
		}
	}

	// Set up audio handler — always install a handler even if no audio consumer
	// is connected yet. The handler routes to a dynamically upgradeable target
	// so that when a WebRTC consumer connects later wanting audio, we can
	// start the ELD→Opus transcoding pipeline without re-running Start().
	c.audioMu.Lock()
	if audioTrack != nil {
		c.audioTrack = audioTrack
		needsTranscoding := audioTrack.Codec.Name == core.CodecOpus

		if needsTranscoding {
			c.startForwardAudio()
		} else {
			// Direct ELD passthrough (consumer natively supports ELD)
			c.audioHandler = func(packet *rtp.Packet) {
				if videoTrack == nil {
					deadline.Reset(core.ConnDeadline)
				}
				audioTrack.WriteRTP(packet)
				c.Recv += len(packet.Payload)
			}
			c.audioSession.OnReadRTP = timekeeper(c.audioHandler)
		}
	} else {
		// No audio consumer yet — install a no-op handler that keeps the
		// deadline alive if video is also absent, and can be upgraded later
		// via startForwardAudio() or setAudioHandler().
		c.audioSession.OnReadRTP = func(packet *rtp.Packet) {
			// Camera is sending audio but no consumer wants it yet.
			// Drop silently — the bytes are counted for deadline keepalive.
			if videoTrack == nil {
				deadline.Reset(core.ConnDeadline)
			}
		}
	}
	c.audioMu.Unlock()

	<-deadline.C

	return nil
}

func (c *Client) Stop() error {
	// close the connection first, it unblocks a camera request that is made
	// with backchannelMu held
	err := c.Connection.Stop()

	c.backchannelMu.Lock()
	c.backchannelStopped = true
	c.stopBackchannel()
	c.backchannelMu.Unlock()

	if c.forwardAudio != nil {
		c.forwardAudio.Close()
	}

	if c.videoSession != nil && c.videoSession.Remote != nil {
		c.srtp.DelSession(c.videoSession)
	}
	if c.audioSession != nil && c.audioSession.Remote != nil {
		c.srtp.DelSession(c.audioSession)
	}

	return err
}

func (c *Client) trackByKind(kind string) *core.Receiver {
	for _, receiver := range c.Receivers {
		if receiver.Codec.Kind() == kind {
			return receiver
		}
	}
	return nil
}

func (c *Client) startMJPEG() error {
	receiver := c.Receivers[0]

	for {
		b, err := c.hap.GetImage(1920, 1080)
		if err != nil {
			return err
		}

		c.Recv += len(b)

		packet := &rtp.Packet{
			Header:  rtp.Header{Timestamp: core.Now90000()},
			Payload: b,
		}
		receiver.WriteRTP(packet)
	}
}

func (c *Client) srtpEndpoint() *srtp.Endpoint {
	return &srtp.Endpoint{
		Addr:       c.hap.LocalIP(),
		Port:       uint16(c.srtp.Port()),
		MasterKey:  []byte(core.RandString(16, 0)),
		MasterSalt: []byte(core.RandString(14, 0)),
		SSRC:       rand.Uint32(),
	}
}

func timekeeper(handler core.HandlerFunc) core.HandlerFunc {
	const sampleRate = 16000
	const sampleSize = 480

	var send time.Duration
	var firstTime time.Time

	return func(packet *rtp.Packet) {
		now := time.Now()

		if send != 0 {
			elapsed := now.Sub(firstTime) * sampleRate / time.Second
			if send+sampleSize > elapsed {
				return // drop overflow frame
			}
		} else {
			firstTime = now
		}

		send += sampleSize

		packet.Timestamp = uint32(send)

		handler(packet)
	}
}
