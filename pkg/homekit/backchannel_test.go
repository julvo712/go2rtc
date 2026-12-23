package homekit

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
	psrtp "github.com/pion/srtp/v3"
	"github.com/stretchr/testify/require"
)

// one LOAS frame with a single zero byte as AAC payload, every 10 ms
const fakeEncoder = `while :; do printf '\126\340\003\200\200\000'; sleep 0.01; done`

var testTiming = backchannelTiming{
	idle:  150 * time.Millisecond,
	flush: 20 * time.Millisecond,
	retry: 50 * time.Millisecond,
}

type packetRecorder struct {
	mu      sync.Mutex
	packets []rtp.Header
}

func (r *packetRecorder) write(packet *rtp.Packet) {
	r.mu.Lock()
	r.packets = append(r.packets, packet.Header)
	r.mu.Unlock()
}

func (r *packetRecorder) headers() []rtp.Header {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.packets)
}

func opusPacket() *rtp.Packet {
	return &rtp.Packet{Header: rtp.Header{Version: 2}, Payload: []byte{0xFC, 0xFF, 0xFE}}
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	require.Eventually(t, cond, 5*time.Second, 5*time.Millisecond, msg)
}

func startTestPipeline(t *testing.T, bin string, timing backchannelTiming) (*backchannelPipeline, *packetRecorder) {
	t.Setenv("TMPDIR", t.TempDir())
	rec := &packetRecorder{}
	p, err := startBackchannelPipeline(&eldEncoder{bin: bin}, 16000, timing, newRTPSequencer(480, 16000), rec.write)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p, rec
}

func sdpFiles(t *testing.T) []string {
	files, err := filepath.Glob(filepath.Join(os.TempDir(), "go2rtc-*.sdp"))
	require.NoError(t, err)
	return files
}

func TestBackchannelIdleStopsAndResumes(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	p, rec := startTestPipeline(t, bin, testTiming)

	eventually(t, func() bool { return len(rec.headers()) > 3 }, "no frames")
	eventually(t, func() bool { return !pidExists(pids()[0]) }, "encoder still runs")
	eventually(t, func() bool { return len(sdpFiles(t)) == 0 }, "sdp file left")

	// without packets it has to stay down
	time.Sleep(2 * testTiming.retry)
	require.Len(t, pids(), 1)
	before := len(rec.headers())

	p.WriteRTP(opusPacket())
	eventually(t, func() bool { return len(rec.headers()) > before+3 }, "not resumed")
	require.Len(t, pids(), 2)

	for i, h := range rec.headers() {
		require.Equal(t, uint16(i), h.SequenceNumber)
	}
}

func TestBackchannelManyIdleCycles(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	timing := testTiming
	timing.idle = 60 * time.Millisecond
	timing.retry = time.Hour // an idle stop must not count as a crash
	p, rec := startTestPipeline(t, bin, timing)

	for i := 1; i <= 15; i++ {
		eventually(t, func() bool { return len(pids()) == i && !pidExists(pids()[i-1]) }, "encoder still runs")
		// the process is gone slightly before the pipeline has noticed
		eventually(t, func() bool { return len(sdpFiles(t)) == 0 }, "sdp file left")
		p.WriteRTP(opusPacket())
		eventually(t, func() bool { return len(pids()) == i+1 }, "not resumed")
	}

	before := len(rec.headers())
	eventually(t, func() bool {
		p.WriteRTP(opusPacket())
		return len(rec.headers()) > before+10
	}, "no frames after idle cycles")
}

func TestBackchannelCrashBackoff(t *testing.T) {
	require.Equal(t, time.Second, defaultBackchannelTiming.retry)

	bin, pids := fakeFFmpeg(t, "exit 1")
	timing := testTiming
	timing.idle = time.Hour
	p, _ := startTestPipeline(t, bin, timing)

	start := time.Now()
	for len(pids()) < 20 {
		require.Less(t, time.Since(start), 20*time.Second, "gave up")
		p.WriteRTP(opusPacket())
		time.Sleep(time.Millisecond)
	}
	require.GreaterOrEqual(t, time.Since(start), 18*timing.retry)

	// no packets, no retries
	time.Sleep(timing.retry)
	n := len(pids())
	time.Sleep(4 * timing.retry)
	require.Len(t, pids(), n)
}

func TestBackchannelQueue(t *testing.T) {
	bin, _ := fakeFFmpeg(t, "exec sleep 100")
	timing := testTiming
	timing.idle = time.Hour
	timing.flush = 300 * time.Millisecond
	p, _ := startTestPipeline(t, bin, timing)

	// take over the port the fake never binds
	eventually(t, func() bool { return len(sdpFiles(t)) == 1 }, "no sdp file")
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: sdpPort(t)})
	require.NoError(t, err)
	defer conn.Close()

	start := time.Now()
	for i := 0; i < 130; i++ {
		packet := opusPacket()
		packet.Timestamp = uint32(i)
		p.WriteRTP(packet)
	}

	buf := make([]byte, 1500)
	for i := 30; i < 130; i++ {
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
		n, err := conn.Read(buf)
		require.NoError(t, err)
		if i == 30 {
			require.GreaterOrEqual(t, time.Since(start), 200*time.Millisecond)
		}
		var packet rtp.Packet
		require.NoError(t, packet.Unmarshal(buf[:n]))
		require.Equal(t, uint32(i), packet.Timestamp)
		require.Equal(t, uint8(111), packet.PayloadType)
	}
}

func sdpPort(t *testing.T) (port int) {
	b, err := os.ReadFile(sdpFiles(t)[0])
	require.NoError(t, err)
	_, s, _ := strings.Cut(string(b), "m=audio ")
	_, err = fmt.Sscan(s, &port)
	require.NoError(t, err)
	return
}

func TestBackchannelEncoderArgs(t *testing.T) {
	enc := &eldEncoder{bin: "ffmpeg", frameLength: true, eldSbr: true}
	require.Equal(t, uint32(480), enc.step())
	args := enc.args("test.sdp", 24000)

	value := func(name string) string {
		i := slices.Index(args, name)
		require.GreaterOrEqual(t, i, 0, name)
		return args[i+1]
	}
	require.Equal(t, "24000", value("-ar"))
	require.Equal(t, "480", value("-frame_length"))
	require.Equal(t, "3600", value("-listen_timeout"))
	require.Less(t, slices.Index(args, "-listen_timeout"), slices.Index(args, "-i"))
	require.Equal(t, "1", value("-eld_sbr"))
	require.NotContains(t, enc.args("test.sdp", 8000), "-eld_sbr")

	enc = &eldEncoder{bin: "ffmpeg"}
	require.Equal(t, uint32(512), enc.step())
	require.NotContains(t, enc.args("test.sdp", 16000), "-frame_length")
}

// testClient is a producer after Start() with an SRTP session to a local
// socket. The camera API is a closed connection, so unmuting fails fast.
func testClient(t *testing.T, bin string) (c *Client, readSeq func() uint16) {
	t.Setenv("TMPDIR", t.TempDir())

	key, salt := make([]byte, 16), make([]byte, 14)
	rx, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rx.Close() })

	c = &Client{
		hap:  &hap.Client{},
		srtp: srtp.NewServer("127.0.0.1:0"),
		probeEncoder: func() (*eldEncoder, error) {
			return &eldEncoder{bin: bin, frameLength: true}, nil
		},
		audioSession: &srtp.Session{
			PayloadType:  110,
			RTCPInterval: time.Hour,
			Local:        &srtp.Endpoint{Addr: "127.0.0.1", MasterKey: key, MasterSalt: salt, SSRC: 1},
			Remote: &srtp.Endpoint{
				Addr: "127.0.0.1", Port: uint16(rx.LocalAddr().(*net.UDPAddr).Port),
				MasterKey: key, MasterSalt: salt, SSRC: 2,
			},
		},
		backchannelReady: true,
	}
	local, remote := net.Pipe()
	_ = remote.Close()
	c.hap.Conn = local
	c.srtp.AddSession(c.audioSession)
	t.Cleanup(func() { c.srtp.DelSession(c.audioSession) })
	t.Cleanup(func() { _ = c.Stop() })

	dec, err := psrtp.CreateContext(key, salt, psrtp.ProtectionProfileAes128CmHmacSha1_80, psrtp.SRTPReplayProtection(64))
	require.NoError(t, err)

	buf := make([]byte, 2048)
	return c, func() uint16 {
		require.NoError(t, rx.SetReadDeadline(time.Now().Add(5*time.Second)))
		n, _, err := rx.ReadFrom(buf)
		require.NoError(t, err)
		b, err := dec.DecryptRTP(nil, buf[:n], nil)
		require.NoError(t, err)
		var packet rtp.Packet
		require.NoError(t, packet.Unmarshal(b))
		return packet.SequenceNumber
	}
}

func micTrack(codecName string) (*core.Media, *core.Codec, *core.Receiver) {
	codec := &core.Codec{Name: codecName, ClockRate: 48000, Channels: 2}
	media := &core.Media{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{codec}}
	return media, codec, core.NewReceiver(media, codec)
}

func TestSecondMicReplacesFirst(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	c, readSeq := testClient(t, bin)

	media, codec, track1 := micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track1))
	first, sender1 := c.backchannel, c.Senders[0]
	for i := 0; i < 5; i++ {
		require.Equal(t, uint16(i), readSeq())
	}

	media, codec, track2 := micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track2))
	second := c.backchannel
	require.NotSame(t, first, second)
	waitDone(t, first.done)
	eventually(t, func() bool { return len(pids()) == 2 }, "second encoder not started")
	require.False(t, pidExists(pids()[0]))
	require.Len(t, sdpFiles(t), 1)

	require.Empty(t, track1.Senders())
	require.Equal(t, "closed", sender1.State())
	require.Len(t, c.Senders, 1)
	require.NotSame(t, sender1, c.Senders[0])

	track1.Close()

	for i := 5; i < 50; i++ {
		require.Equal(t, uint16(i), readSeq())
	}
	require.True(t, pidExists(pids()[1]))
	require.Len(t, track2.Senders(), 1)
}

// a mic that already sends ELD bypasses the encoder, but shares the session
func TestDirectMicSharesSequence(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	c, readSeq := testClient(t, bin)

	media, codec, track := micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track))
	require.Equal(t, uint16(0), readSeq())

	media, codec, track = micTrack(core.CodecELD)
	require.NoError(t, c.AddTrack(media, codec, track))
	require.Nil(t, c.backchannel)
	require.False(t, pidExists(pids()[0]))

	for i := 0; i < 3; i++ {
		track.WriteRTP(&rtp.Packet{Header: rtp.Header{SequenceNumber: uint16(40000 + i)}, Payload: []byte{1}})
	}
	media, codec, track = micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track))

	for i := 1; i < 20; i++ {
		require.Equal(t, uint16(i), readSeq())
	}
}

func TestStopClosesPipeline(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	c, readSeq := testClient(t, bin)

	media, codec, track := micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track))
	readSeq()
	require.Len(t, sdpFiles(t), 1)
	pipeline := c.backchannel

	require.NoError(t, c.Stop())
	waitDone(t, pipeline.done)
	require.False(t, pidExists(pids()[0]))
	require.Empty(t, sdpFiles(t))

	// a late packet or mic must not bring the encoder back
	pipeline.WriteRTP(opusPacket())
	require.Error(t, c.AddTrack(media, codec, track))
	require.Len(t, pids(), 1)
}

// Start itself needs a paired camera, so this only runs its backchannel part
func TestMicBeforeStartIsDeferred(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	c, readSeq := testClient(t, bin)
	c.backchannelReady = false

	media, codec, track := micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track))
	require.Nil(t, c.backchannel)
	require.Empty(t, pids())
	// streams forgets mics without senders, they would be lost on reconnect
	require.True(t, track.HasSenders())

	c.startDeferredBackchannel()
	for i := 0; i < 5; i++ {
		require.Equal(t, uint16(i), readSeq())
	}
	require.Len(t, pids(), 1)
	require.Len(t, track.Senders(), 1)
}

func TestMicBeforeStartAfterStop(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	c, _ := testClient(t, bin)
	c.backchannelReady = false

	media, codec, track := micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track))
	require.NoError(t, c.Stop())
	require.False(t, track.HasSenders())

	c.startDeferredBackchannel()
	require.Nil(t, c.backchannel)
	require.Empty(t, pids())
}

func TestFailedMicKeepsCurrent(t *testing.T) {
	bin, pids := fakeFFmpeg(t, fakeEncoder)
	c, readSeq := testClient(t, bin)

	media, codec, track1 := micTrack(core.CodecOpus)
	require.NoError(t, c.AddTrack(media, codec, track1))
	require.Equal(t, uint16(0), readSeq())

	c.probeEncoder = func() (*eldEncoder, error) { return nil, errors.New("no encoder") }
	media, codec, track2 := micTrack(core.CodecOpus)
	require.Error(t, c.AddTrack(media, codec, track2))

	require.Len(t, track1.Senders(), 1)
	require.Empty(t, track2.Senders())
	require.True(t, pidExists(pids()[0]))
	for i := 1; i < 50; i++ {
		require.Equal(t, uint16(i), readSeq())
	}
}

// the first encoder crashes, the second one has to get only recent packets
func TestBackchannelCrashDropsOldPackets(t *testing.T) {
	bin, pids := fakeFFmpeg(t, `[ $(wc -l < "$(dirname "$0")/pids") -gt 1 ] && exec sleep 100; exit 1`)
	timing := backchannelTiming{idle: time.Hour, flush: 300 * time.Millisecond, retry: time.Second}
	p, _ := startTestPipeline(t, bin, timing)

	sent, restart := 0, 0
	send := func() {
		packet := opusPacket()
		packet.Timestamp = uint32(sent)
		p.WriteRTP(packet)
		sent++
		time.Sleep(10 * time.Millisecond)
	}
	for start := time.Now(); restart == 0; send() {
		require.Less(t, time.Since(start), 5*time.Second)
		if len(pids()) == 2 {
			restart = sent
		}
	}
	require.Greater(t, restart, 50)

	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: sdpPort(t)})
	require.NoError(t, err)
	defer conn.Close()
	for i := 0; i < 50; i++ {
		send()
	}

	buf := make([]byte, 1500)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	n, err := conn.Read(buf)
	require.NoError(t, err)
	var packet rtp.Packet
	require.NoError(t, packet.Unmarshal(buf[:n]))
	require.InDelta(t, restart, int(packet.Timestamp), 10)
}

// FDK-AAC repeats the StreamMuxConfig in every 10th frame, together with audio
func TestExtractAACWithMuxConfig(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame string
		size  int
	}{
		{"16kHz", "2000f8f0312c00bc001c121f98b4a1c0623010ce5f60f8f8034f628627ae00e3196f92604fa915b3949b5a25d194b5de5545b89b437e47b8402324f54bb97b2ecbed6235beddfa85b9cf23c0002e001201d60000", 72},
		{"24kHz", "2000f8ec3126a00001c1ac0ab6662908107ae475a0d490a391e78c752e40f22e5d8eb9ba03a374512654cede4821c54508d0d9544c5c0682aa25a16030155400", 53},
		{"8kHz without SBR", "2000f8f6300013150f4f51ecc710461ff607f87dc0069494f007588ca5aa480077a6cd634d5eafe97018ecdfaaec9f7d4bee1d11f72e93caa030666b3e0048d189e738264d1680c4018f05553e81eef67ce956b5af44c3a422aa6aac52038c8f12c6398000b0507651a5950b01ae48a0852d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2800", 168},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := hex.DecodeString(tc.frame)
			require.NoError(t, err)
			require.Len(t, extractAACFromAME(b), tc.size)

			for i := range b {
				extractAACFromAME(b[:i]) // must not panic
			}
		})
	}
}

func TestProbeCachesOnlySuccess(t *testing.T) {
	broken := filepath.Join(t.TempDir(), "broken")
	noOptions := filepath.Join(t.TempDir(), "no-options")
	bin, pids := fakeFFmpeg(t, fmt.Sprintf(`[ -e '%s' ] && exit 1
case "$*" in *frame_length*|*eld_sbr*) [ -e '%s' ] && exit 1;; esac
exit 0`, broken, noOptions))
	prober := &eldProber{bins: []string{"/nonexistent/ffmpeg", bin}}

	require.NoError(t, os.WriteFile(broken, nil, 0o600))
	_, err := prober.probe()
	require.Error(t, err)
	require.NoError(t, os.Remove(broken))

	require.NoError(t, os.WriteFile(noOptions, nil, 0o600))
	encoder, err := prober.probe()
	require.NoError(t, err)
	require.Equal(t, &eldEncoder{bin: bin}, encoder)
	require.NoError(t, os.Remove(noOptions))

	want := &eldEncoder{bin: bin, frameLength: true, eldSbr: true}
	encoder, err = prober.probe()
	require.NoError(t, err)
	require.Equal(t, want, encoder)

	n := len(pids())
	encoder, err = prober.probe()
	require.NoError(t, err)
	require.Equal(t, want, encoder)
	require.Len(t, pids(), n, "success is not cached")
}
