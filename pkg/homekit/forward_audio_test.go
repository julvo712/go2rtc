package homekit

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/hap/camera"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

// fakeDecoder sends an Opus packet every 20 ms to the port of the last
// argument, with a different first sequence number and timestamp on every start.
// Bash splits a packet at a newline byte. The range of i has none in the high
// bytes, so this only drops single packets.
const fakeDecoder = `for url; do :; done
exec bash -c 'exec 3>/dev/udp/127.0.0.1/$0
i=$((20000 + $$ % 8 * 1000))
while :; do
  printf "$(printf "\\\\x80\\\\x61\\\\x%02x\\\\x%02x\\\\x%02x\\\\x%02x\\\\x%02x\\\\x%02x\\\\x00\\\\x00\\\\x00\\\\x07\\\\xfc" \
    $((i>>8&255)) $((i&255)) $((i*960>>24&255)) $((i*960>>16&255)) $((i*960>>8&255)) $((i*960&255)))" >&3
  i=$((i+1))
  sleep 0.02
done' "${url##*:}"`

var testForwardTiming = forwardTiming{
	idle:  200 * time.Millisecond,
	retry: 50 * time.Millisecond,
}

var (
	audioRecv = &core.Media{Kind: core.KindAudio, Direction: core.DirectionRecvonly}
	videoRecv = &core.Media{Kind: core.KindVideo, Direction: core.DirectionRecvonly}
)

func eldCodec() *core.Codec {
	return &core.Codec{Name: core.CodecELD, ClockRate: 16000, Channels: 1}
}

func opusCodec() *core.Codec {
	return &core.Codec{Name: core.CodecOpus, ClockRate: 48000, Channels: 2}
}

func forwardClient(t *testing.T, bin string) *Client {
	c, _ := testClient(t, bin)
	c.forwardTiming = testForwardTiming
	return c
}

func getTrack(t *testing.T, c *Client, media *core.Media, codec *core.Codec) *core.Receiver {
	track, err := c.GetTrack(media, codec)
	require.NoError(t, err)
	return track
}

func addViewer(track *core.Receiver) (*core.Sender, *packetRecorder) {
	rec := &packetRecorder{}
	sender := core.NewSender(track.Media, track.Codec)
	sender.Handler = rec.write
	sender.HandleRTP(track)
	return sender, rec
}

func eldPacket(seq uint16) *rtp.Packet {
	return &rtp.Packet{
		Header:  rtp.Header{Version: 2, PayloadType: 110, SequenceNumber: seq, Timestamp: 1000000 + uint32(seq)*480, SSRC: 2},
		Payload: []byte{0, 16, 0, 8, 0},
	}
}

// feed sends a camera packet every 5 ms, like the SRTP goroutine.
func feed(t *testing.T, handle func(packet *rtp.Packet)) (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for seq := uint16(0); ; seq++ {
			select {
			case <-quit:
				return
			case <-time.After(5 * time.Millisecond):
				handle(eldPacket(seq))
			}
		}
	}()
	var once sync.Once
	stop = func() {
		once.Do(func() { close(quit) })
		<-done
	}
	t.Cleanup(stop)
	return
}

func requireContinuous(t *testing.T, headers []rtp.Header) {
	t.Helper()
	for i := 1; i < len(headers); i++ {
		require.Equal(t, headers[i-1].SequenceNumber+1, headers[i].SequenceNumber)
		step := int32(headers[i].Timestamp - headers[i-1].Timestamp)
		require.GreaterOrEqual(t, step, int32(960))
		require.Less(t, step, int32(48000))
		require.Equal(t, headers[0].SSRC, headers[i].SSRC)
	}
}

// fakeCamera is a HomeKit accessory that accepts every stream request.
type fakeCamera struct {
	acc     *hap.Accessory
	session *srtp.Session                 // audio from the camera
	hang    atomic.Pointer[chan struct{}] // no answers until closed
	hanging atomic.Int32                  // requests that had to wait for hang
}

// stall stops the answers until the returned func is called.
func (f *fakeCamera) stall(t *testing.T) (resume func()) {
	hang := make(chan struct{})
	resume = sync.OnceFunc(func() { close(hang) })
	t.Cleanup(resume)
	f.hang.Store(&hang)
	return
}

func (f *fakeCamera) GetPair(string) []byte              { return nil }
func (f *fakeCamera) AddPair(string, []byte, byte)       {}
func (f *fakeCamera) DelPair(string)                     {}
func (f *fakeCamera) GetImage(net.Conn, int, int) []byte { return nil }
func (f *fakeCamera) GetAccessories(net.Conn) []*hap.Accessory {
	if hang := f.hang.Load(); hang != nil {
		f.hanging.Add(1)
		<-*hang
	}
	return []*hap.Accessory{f.acc}
}

func (f *fakeCamera) GetCharacteristic(_ net.Conn, _ uint8, iid uint64) any {
	return f.acc.GetCharacterByID(iid).Value
}

func (f *fakeCamera) SetCharacteristic(_ net.Conn, _ uint8, iid uint64, value any) {
	char := f.acc.GetCharacterByID(iid)
	if char.Type != camera.TypeSetupEndpoints {
		return
	}
	var req camera.SetupEndpointsRequest
	if err := tlv8.UnmarshalBase64(value.(string), &req); err != nil {
		return
	}
	crypto := camera.SRTPCryptoSuite{MasterKey: strings.Repeat("k", 16), MasterSalt: strings.Repeat("s", 14)}
	f.session.Local.MasterKey, f.session.Local.MasterSalt = []byte(crypto.MasterKey), []byte(crypto.MasterSalt)
	f.session.Remote = &srtp.Endpoint{
		Addr: req.Address.IPAddr, Port: req.Address.AudioRTPPort, SSRC: 1,
		MasterKey: []byte(req.AudioCrypto.MasterKey), MasterSalt: []byte(req.AudioCrypto.MasterSalt),
	}
	_ = char.Write(camera.SetupEndpointsResponse{
		SessionID:   req.SessionID,
		Address:     camera.Address{IPAddr: "127.0.0.1", VideoRTPPort: 9, AudioRTPPort: 9},
		VideoCrypto: crypto, AudioCrypto: crypto, VideoSSRC: 3, AudioSSRC: 2,
	})
}

func (f *fakeCamera) serve(ln net.Listener) {
	conn, err := ln.Accept()
	if err != nil {
		return
	}
	defer conn.Close()

	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	req, err := http.ReadRequest(rw.Reader)
	if err != nil {
		return
	}
	srv := &hap.Server{DeviceID: "camera", DevicePrivate: hap.GenerateKey()}
	_, key, err := srv.PairVerify(req, rw)
	if err != nil {
		return
	}
	if controller, err := hap.NewConn(conn, rw, key, false); err == nil {
		_ = ServerHandler(f)(controller)
	}
}

// dialCamera returns a producer before Start() and a func that sends an audio
// packet from the camera, once Start() is running.
func dialCamera(t *testing.T, bin string) (c *Client, send func(packet *rtp.Packet)) {
	_, c, send = dialFakeCamera(t, bin)
	return
}

func dialFakeCamera(t *testing.T, bin string) (cam *fakeCamera, c *Client, send func(packet *rtp.Packet)) {
	t.Setenv("TMPDIR", t.TempDir())

	cam = &fakeCamera{
		acc:     camera.NewAccessory("test", "test", "test", "test", "1.0"),
		session: &srtp.Session{PayloadType: 110, RTCPInterval: time.Hour, Local: &srtp.Endpoint{SSRC: 2}},
	}
	require.NoError(t, cam.acc.GetCharacter(camera.TypeSupportedAudioStreamConfiguration).Write(
		camera.SupportedAudioStreamConfiguration{Codecs: []camera.AudioCodecConfiguration{{
			CodecType:   camera.AudioCodecTypeAACELD,
			CodecParams: []camera.AudioCodecParameters{{Channels: 1, SampleRate: []byte{camera.AudioCodecSampleRate16Khz}}},
		}}},
	))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go cam.serve(ln)

	port, err := freeRTPPort()
	require.NoError(t, err)

	server := srtp.NewServer(fmt.Sprintf("127.0.0.1:%d", port))
	c, err = Dial(fmt.Sprintf(
		"homekit://%s?device_id=camera&client_id=test&client_private=%s",
		ln.Addr(), hex.EncodeToString(hap.GenerateKey()),
	), server)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Stop() })
	c.probeEncoder = func() (*eldEncoder, error) { return &eldEncoder{bin: bin}, nil }
	c.forwardTiming = testForwardTiming
	require.NotEmpty(t, c.GetMedias())

	camServer := srtp.NewServer("127.0.0.1:0")
	var once sync.Once
	return cam, c, func(packet *rtp.Packet) {
		if server.GetSession(2) == nil {
			return // not started yet
		}
		once.Do(func() {
			camServer.AddSession(cam.session)
			t.Cleanup(func() { camServer.DelSession(cam.session) })
		})
		_, _ = cam.session.WriteRTP(packet)
	}
}

func start(c *Client) <-chan error {
	done := make(chan error, 1)
	go func() { done <- c.Start() }()
	return done
}

func TestELDTrackBeforeStart(t *testing.T) {
	bin, pids := fakeFFmpeg(t, "exec sleep 100")
	c, send := dialCamera(t, bin)

	_, rec := addViewer(getTrack(t, c, audioRecv, eldCodec()))
	start(c)
	feed(t, send)

	eventually(t, func() bool { return len(rec.headers()) > 3 }, "no packets")
	for i, h := range rec.headers() {
		require.Equal(t, uint32(i+1)*480, h.Timestamp)
	}
	require.Empty(t, pids())
}

func TestOpusAndELDTogether(t *testing.T) {
	for _, names := range [][]string{{core.CodecOpus, core.CodecELD}, {core.CodecELD, core.CodecOpus}} {
		t.Run(strings.Join(names, " "), func(t *testing.T) {
			bin, pids := fakeFFmpeg(t, fakeDecoder)
			c := forwardClient(t, bin)

			recs := map[string]*packetRecorder{}
			for _, name := range names {
				codec := opusCodec()
				if name == core.CodecELD {
					codec = eldCodec()
				}
				track := getTrack(t, c, audioRecv, codec)
				require.Same(t, track, getTrack(t, c, audioRecv, codec))
				_, recs[name] = addViewer(track)
			}
			feed(t, c.handleAudio)

			for _, name := range names {
				eventually(t, func() bool { return len(recs[name].headers()) > 10 }, "no packets for "+name)
			}
			requireContinuous(t, recs[core.CodecOpus].headers())
			require.Len(t, pids(), 1)

			// one timestamp per packet, so the ELD track was only served once
			seen := map[uint32]bool{}
			for _, h := range recs[core.CodecELD].headers() {
				require.False(t, seen[h.Timestamp])
				seen[h.Timestamp] = true
			}
		})
	}
}

func TestForwardStopsWithoutConsumers(t *testing.T) {
	bin, pids := fakeFFmpeg(t, "exec sleep 100")
	c := forwardClient(t, bin)
	track := getTrack(t, c, audioRecv, opusCodec())
	feed(t, c.handleAudio)

	time.Sleep(50 * time.Millisecond)
	require.Empty(t, pids(), "started without a viewer")

	// the streams module reuses the track, GetTrack is not called again
	for i := 1; i <= 3; i++ {
		viewer, _ := addViewer(track)
		eventually(t, func() bool { return len(pids()) == i }, "not started")

		time.Sleep(2 * testForwardTiming.idle)
		require.True(t, pidExists(pids()[i-1]), "stopped with a viewer")

		viewer.Close()
		eventually(t, func() bool { return !pidExists(pids()[i-1]) }, "still runs without viewers")
		eventually(t, func() bool { return len(sdpFiles(t)) == 0 }, "sdp file left")
		time.Sleep(2 * testForwardTiming.retry)
		require.Len(t, pids(), i, "restarted without a viewer")
	}
}

func TestForwardStopsWithoutPackets(t *testing.T) {
	bin, pids := fakeFFmpeg(t, "exec sleep 100")
	c := forwardClient(t, bin)
	addViewer(getTrack(t, c, audioRecv, opusCodec()))

	stop := feed(t, c.handleAudio)
	eventually(t, func() bool { return len(pids()) == 1 }, "not started")
	stop()
	eventually(t, func() bool { return !pidExists(pids()[0]) }, "still runs without packets")

	feed(t, c.handleAudio)
	eventually(t, func() bool { return len(pids()) == 2 }, "not resumed")
}

func TestForwardRestartsAfterExit0(t *testing.T) {
	require.Equal(t, forwardTiming{idle: time.Minute, retry: time.Second}, defaultForwardTiming)

	bin, pids := fakeFFmpeg(t, "exit 0")
	c := forwardClient(t, bin)
	addViewer(getTrack(t, c, audioRecv, opusCodec()))

	begin := time.Now()
	feed(t, c.handleAudio)
	eventually(t, func() bool { return len(pids()) >= 10 }, "gave up")
	require.GreaterOrEqual(t, time.Since(begin), 9*testForwardTiming.retry)
}

func TestForwardStartFailureLogged(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	defer log.SetOutput(os.Stderr)

	c := forwardClient(t, "ffmpeg")
	var probes atomic.Int32
	c.probeEncoder = func() (*eldEncoder, error) {
		probes.Add(1)
		return nil, errors.New("test")
	}
	addViewer(getTrack(t, c, audioRecv, opusCodec()))
	stop := feed(t, c.handleAudio)
	eventually(t, func() bool { return probes.Load() > 5 }, "no retries")

	stop()
	_ = c.Stop()
	require.Equal(t, 1, strings.Count(buf.String(), "start failed: test"))
}

func TestForwardContinuousAfterRestart(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeDecoder)
	c := forwardClient(t, bin)
	_, rec := addViewer(getTrack(t, c, audioRecv, opusCodec()))
	feed(t, c.handleAudio)

	for i := 1; i <= 4; i++ {
		before := len(rec.headers())
		eventually(t, func() bool { return len(pids()) == i && len(rec.headers()) > before+5 }, "no packets")
		proc, err := os.FindProcess(pids()[i-1])
		require.NoError(t, err)
		require.NoError(t, proc.Kill())
		eventually(t, func() bool { return len(pids()) == i+1 }, "not restarted")
	}
	requireContinuous(t, rec.headers())
}

func TestAudioOnlyKeepsDeadline(t *testing.T) {
	bin, _ := fakeFFmpeg(t, "exec sleep 100")
	c, send := dialCamera(t, bin)
	addViewer(getTrack(t, c, audioRecv, opusCodec()))

	done := start(c)
	stop := feed(t, send)
	select {
	case err := <-done:
		require.Fail(t, "Start returned", "%v", err)
	case <-time.After(core.ConnDeadline + 2*time.Second):
	}

	stop()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(core.ConnDeadline + 2*time.Second):
		require.Fail(t, "Start still runs without packets")
	}
}

func TestVideoTrackIgnoresAudioForDeadline(t *testing.T) {
	bin, _ := fakeFFmpeg(t, "exec sleep 100")
	c, send := dialCamera(t, bin)
	getTrack(t, c, videoRecv, c.Medias[0].Codecs[0])
	addViewer(getTrack(t, c, audioRecv, opusCodec()))

	done := start(c)
	feed(t, send)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(core.ConnDeadline + 2*time.Second):
		require.Fail(t, "Start still runs without video")
	}
}

func TestStopClosesForwardAudio(t *testing.T) {
	bin, pids := fakeFFmpeg(t, "exec sleep 100")
	c := forwardClient(t, bin)
	track := getTrack(t, c, audioRecv, opusCodec())
	addViewer(track)
	feed(t, c.handleAudio)
	eventually(t, func() bool { return len(pids()) == 1 }, "not started")

	_ = c.Stop()
	require.False(t, pidExists(pids()[0]))
	require.Empty(t, sdpFiles(t))

	// late packets with a late viewer
	addViewer(track)
	time.Sleep(4 * testForwardTiming.retry)
	require.Len(t, pids(), 1)
}

func TestStopBeforeSessionsAdded(t *testing.T) {
	c, _ := testClient(t, "ffmpeg")
	c.srtp.DelSession(c.audioSession)
	c.videoSession = &srtp.Session{Local: c.audioSession.Local, Remote: c.audioSession.Remote}

	_ = c.Stop()
	require.False(t, c.addSessions())
	require.Nil(t, c.srtp.GetSession(c.audioSession.Remote.SSRC))
}

func TestHandleAudioNeverBlocks(t *testing.T) {
	c := forwardClient(t, "ffmpeg")
	release := make(chan struct{})
	c.probeEncoder = func() (*eldEncoder, error) {
		<-release
		return nil, fmt.Errorf("test")
	}
	addViewer(getTrack(t, c, audioRecv, opusCodec()))
	_, rec := addViewer(getTrack(t, c, audioRecv, eldCodec()))

	done := make(chan struct{})
	go func() {
		for i := 0; i < 5*forwardQueueSize; i++ {
			c.handleAudio(eldPacket(uint16(i)))
		}
		close(done)
	}()
	waitDone(t, done)
	eventually(t, func() bool { return len(rec.headers()) > 0 }, "no ELD packets")
	close(release)
}

func TestForwardGetsOriginalPacket(t *testing.T) {
	c := &Client{forwardAudio: &forwardAudioPipeline{input: make(chan *rtp.Packet, 1)}}
	_, rec := addViewer(getTrack(t, c, audioRecv, eldCodec()))
	addViewer(getTrack(t, c, audioRecv, opusCodec()))

	packet := eldPacket(7)
	c.handleAudio(packet)
	eventually(t, func() bool { return len(rec.headers()) == 1 }, "no ELD packet")
	require.Equal(t, uint32(480), rec.headers()[0].Timestamp)
	require.Same(t, packet, <-c.forwardAudio.input)
	require.Equal(t, eldPacket(7), packet)
}

func TestForwardInput(t *testing.T) {
	args := strings.Join(forwardArgs("test.sdp", 5000), " ")
	require.Contains(t, args, "-listen_timeout 3600 -f sdp -i test.sdp ")
	require.True(t, strings.HasSuffix(args, " rtp://127.0.0.1:5000"))

	t.Setenv("TMPDIR", t.TempDir())
	name, err := writeELDSDP(5002, 24000, "f8ec2000")
	require.NoError(t, err)
	b, err := os.ReadFile(name)
	require.NoError(t, err)
	require.Contains(t, string(b), "m=audio 5002 RTP/AVP 110\r\na=rtpmap:110 MPEG4-GENERIC/24000/1\r\n")
	require.Contains(t, string(b), "config=f8ec2000\r\n")
}
