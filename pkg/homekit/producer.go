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
	backchannelPending *core.Sender                // placeholder until the mic is started
	backchannel        *backchannelPipeline        // ffmpeg Opus→AAC-ELD transcoder
	probeEncoder       func() (*eldEncoder, error) // replaced in tests
	sequencer          *rtpSequencer               // numbers all packets to audioSession

	// audioMu protects Receivers and the fields below. Consumers can request
	// audio at any time, also before Start or a long time after it.
	audioMu       sync.Mutex
	audioTracks   map[*core.Receiver]core.HandlerFunc // consumer tracks with camera audio
	audioDeadline *time.Timer                         // extended by audio, only without video
	forwardAudio  *forwardAudioPipeline               // ffmpeg ELD→Opus transcoder (camera mic → browser)
	forwardTiming forwardTiming                       // replaced in tests
	sessionsAdded bool                                // both SRTP sessions, set by Start
	stopped       bool                                // set by Stop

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

		probeEncoder:  probeELDEncoder,
		forwardTiming: defaultForwardTiming,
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

	// A dead camera must not block the caller, real ones can need over a second.
	_ = c.hap.Conn.SetDeadline(time.Now().Add(core.ConnDeadline))
	defer c.hap.Conn.SetDeadline(time.Time{})

	acc, err := c.hap.GetFirstAccessory()
	if err != nil {
		// a late answer would be read as the response to the next request
		_ = c.hap.Close()
		return nil
	}

	// Some cameras (ex. Logitech Circle 2) expose several RTP stream
	// services and the first one is a stub: streaming status "unavailable"
	// and a video config carrying no VideoAttrs. acc.GetCharacter() scans
	// the whole accessory and returns that one. Pick the richest service
	// that actually parses, like GetFreeStream() does on the stream side.
	found := false
	for _, srv := range acc.Services {
		charVideo := srv.GetCharacter(camera.TypeSupportedVideoStreamConfiguration)
		charAudio := srv.GetCharacter(camera.TypeSupportedAudioStreamConfiguration)
		if charVideo == nil || charAudio == nil {
			continue
		}

		var videoConfig camera.SupportedVideoStreamConfiguration
		if charVideo.ReadTLV8(&videoConfig) != nil || len(videoConfig.Codecs) == 0 ||
			len(videoConfig.Codecs[0].CodecParams) == 0 {
			continue
		}

		var audioConfig camera.SupportedAudioStreamConfiguration
		if charAudio.ReadTLV8(&audioConfig) != nil || len(audioConfig.Codecs) == 0 ||
			len(audioConfig.Codecs[0].CodecParams) == 0 {
			continue
		}

		if !found || len(videoConfig.Codecs[0].VideoAttrs) > len(c.videoConfig.Codecs[0].VideoAttrs) {
			c.videoConfig = videoConfig
			c.audioConfig = audioConfig
			found = true
		}
	}
	if !found {
		return nil
	}

	c.SDP = fmt.Sprintf("%+v\n%+v", c.videoConfig, c.audioConfig)

	// Recvonly audio: camera's native codecs (ELD) plus Opus for transcoded output.
	// If a consumer only speaks Opus (e.g. WebRTC), handleAudio transcodes ELD→Opus.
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

	// The streams module forgets a mic track without senders, so it would not
	// be restored after a reconnect. A mic that leaves detaches the placeholder.
	pending := core.NewSender(media, codec).WithParent(track)
	c.releasePending()
	c.backchannelPending = pending

	// If Start() already ran, start backchannel immediately.
	// This handles the case where a mic consumer (e.g. WebRTC) connects after
	// a non-mic consumer (e.g. MSE) already triggered Start().
	if c.backchannelReady {
		if err := c.startBackchannel(); err != nil {
			c.releasePending()
			return fmt.Errorf("homekit: late backchannel start: %w", err)
		}
	}

	return nil
}

// releasePending must be called with backchannelMu held.
func (c *Client) releasePending() {
	if c.backchannelPending != nil {
		c.backchannelPending.Close()
		c.backchannelPending = nil
	}
}

// unmuteSpeaker sets the Speaker service's Mute characteristic to false.
// HomeKit cameras may default to muted; without this the camera ignores
// incoming audio even though SRTP packets are delivered correctly.
//
// The deadline is for all requests together: the stream's producer is locked
// meanwhile, so a dead camera would also block its reconnect.
func (c *Client) unmuteSpeaker() {
	_ = c.hap.Conn.SetDeadline(time.Now().Add(core.ConnDeadline))
	defer c.hap.Conn.SetDeadline(time.Time{})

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

var errMicGone = errors.New("homekit: mic disconnected during start")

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
	if !c.backchannelPending.HasParent() {
		c.releasePending()
		return errMicGone // keep the current mic
	}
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
	gone := !c.backchannelPending.HasParent()
	c.releasePending() // after HandleRTP, so the track always has a sender
	c.backchannelSender = sender
	c.Senders = append(c.Senders, sender)
	if gone {
		c.stopBackchannel()
		return errMicGone
	}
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
	} else {
		c.sequencer.SetStep(step) // the frame size can differ between two mics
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

// GetTrack overrides core.Connection.GetTrack to register audio tracks for
// handleAudio. Nothing is started here: the track is reused for later consumers
// without a new call, so only its senders tell if someone listens.
func (c *Client) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	c.audioMu.Lock()
	defer c.audioMu.Unlock()

	track, err := c.Connection.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}
	if media.Kind == core.KindAudio && media.Direction == core.DirectionRecvonly && c.audioTracks[track] == nil {
		if c.audioTracks == nil {
			c.audioTracks = map[*core.Receiver]core.HandlerFunc{}
		}
		c.audioTracks[track] = c.audioHandler(track)
	}
	return track, nil
}

// audioHandler returns the way of a camera packet to the track. The handler is
// called with audioMu held.
func (c *Client) audioHandler(track *core.Receiver) core.HandlerFunc {
	if track.Codec.Name == core.CodecOpus {
		return func(packet *rtp.Packet) {
			if !track.HasSenders() {
				return
			}
			if c.forwardAudio == nil {
				c.forwardAudio = startForwardAudioPipeline(
					c.probeEncoder, c.audioSpecificConfig(), c.audioSampleRate(), c.forwardTiming, track.WriteRTP,
				)
			}
			c.forwardAudio.WriteRTP(packet)
		}
	}

	handler := timekeeper(track.WriteRTP)
	return func(packet *rtp.Packet) {
		clone := *packet // timekeeper changes the timestamp
		handler(&clone)
	}
}

// handleAudio gets all audio packets from the camera, in the SRTP goroutine.
func (c *Client) handleAudio(packet *rtp.Packet) {
	c.Recv += len(packet.Payload)

	c.audioMu.Lock()
	defer c.audioMu.Unlock()

	if c.stopped {
		return
	}
	if c.audioDeadline != nil {
		c.audioDeadline.Reset(core.ConnDeadline)
	}
	for _, handler := range c.audioTracks {
		handler(packet)
	}
}

// audioSpecificConfig returns the ASC of the camera's AAC-ELD stream as hex.
func (c *Client) audioSpecificConfig() string {
	channels := uint8(1)
	if len(c.audioConfig.Codecs) > 0 && len(c.audioConfig.Codecs[0].CodecParams) > 0 {
		channels = c.audioConfig.Codecs[0].CodecParams[0].Channels
	}
	return hex.EncodeToString(aac.EncodeConfig(aac.TypeAACELD, c.audioSampleRate(), channels, true))
}

func (c *Client) Start() error {
	c.audioMu.Lock()
	receivers := c.Receivers
	videoTrack := c.trackByKind(core.KindVideo)
	c.audioMu.Unlock()

	if receivers == nil {
		return errors.New("producer without tracks")
	}

	if receivers[0].Codec.Name == core.CodecJPEG {
		return c.startMJPEG()
	}

	videoCodec := trackToVideo(videoTrack, &c.videoConfig.Codecs[0], c.MaxWidth, c.MaxHeight)

	// Always negotiate camera's native ELD codec, regardless of consumer codec.
	// If the consumer wants Opus, handleAudio transcodes ELD→Opus via ffmpeg.
	audioCodec := trackToAudio(nil, &c.audioConfig.Codecs[0])

	c.videoSession = &srtp.Session{Local: c.srtpEndpoint()}
	c.audioSession = &srtp.Session{Local: c.srtpEndpoint(), OnReadRTP: c.handleAudio}

	var err error
	c.stream, err = camera.NewStream(c.hap, videoCodec, audioCodec, c.videoSession, c.audioSession, c.Bitrate)
	if err != nil {
		return err
	}

	// handlers have to be complete before the sessions deliver packets
	deadline := time.NewTimer(core.ConnDeadline)
	if videoTrack != nil {
		c.videoSession.OnReadRTP = func(packet *rtp.Packet) {
			deadline.Reset(core.ConnDeadline)
			videoTrack.WriteRTP(packet)
			c.Recv += len(packet.Payload)
		}
	} else {
		c.audioDeadline = deadline
	}

	if !c.addSessions() {
		return errors.New("homekit: stopped during start")
	}

	// Store PayloadType and RTCPInterval so that WriteRTP (backchannel)
	// uses the correct values when sending audio to the camera.
	c.videoSession.PayloadType = videoCodec.RTPParams[0].PayloadType
	c.videoSession.RTCPInterval = toDuration(videoCodec.RTPParams[0].RTCPInterval)
	c.audioSession.PayloadType = audioCodec.RTPParams[0].PayloadType
	c.audioSession.RTCPInterval = toDuration(audioCodec.RTPParams[0].RTCPInterval)

	c.startDeferredBackchannel()

	deadline.Reset(core.ConnDeadline)
	<-deadline.C

	return nil
}

// addSessions returns false if Stop was faster, it would not remove them again.
func (c *Client) addSessions() bool {
	c.audioMu.Lock()
	defer c.audioMu.Unlock()

	if c.stopped {
		return false
	}
	c.srtp.AddSession(c.videoSession)
	c.srtp.AddSession(c.audioSession)
	c.sessionsAdded = true
	return true
}

func (c *Client) Stop() error {
	c.audioMu.Lock()
	c.stopped = true
	forwardAudio := c.forwardAudio
	c.forwardAudio = nil
	c.audioMu.Unlock()

	// before the receivers are closed, because it writes to one of them, and
	// without audioMu, because the SRTP goroutine must not wait for ffmpeg
	if forwardAudio != nil {
		forwardAudio.Close()
	}

	// Close the connection first, it unblocks a camera request that Start makes
	// with backchannelMu held. It can't help a request from AddTrack: streams
	// calls AddTrack and Stop with the same lock, only the deadline ends it.
	err := c.hap.Close()

	c.backchannelMu.Lock()
	c.backchannelStopped = true
	c.stopBackchannel()
	c.releasePending()
	c.backchannelMu.Unlock()

	// after the backchannel, because Start can still change Senders before
	_ = c.Connection.Stop()

	c.audioMu.Lock()
	if c.sessionsAdded {
		c.srtp.DelSession(c.videoSession)
		c.srtp.DelSession(c.audioSession)
		c.sessionsAdded = false
	}
	c.audioMu.Unlock()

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

const timekeeperRate = 16000

func timekeeperSamples(elapsed time.Duration) time.Duration {
	return elapsed / (time.Second / timekeeperRate) // elapsed*rate overflows after 6 days
}

func timekeeper(handler core.HandlerFunc) core.HandlerFunc {
	const sampleSize = 480

	var send time.Duration
	var firstTime time.Time

	return func(packet *rtp.Packet) {
		now := time.Now()

		if send != 0 {
			if send+sampleSize > timekeeperSamples(now.Sub(firstTime)) {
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
