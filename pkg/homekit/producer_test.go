package homekit

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"
)

func TestTimekeeperSamples(t *testing.T) {
	const day = 24 * time.Hour
	require.Equal(t, time.Duration(0), timekeeperSamples(62499*time.Nanosecond))
	require.Equal(t, time.Duration(480), timekeeperSamples(30*time.Millisecond))
	for _, days := range []time.Duration{6, 7, 8, 30, 3650} {
		require.Equal(t, days*86400*16000+480, timekeeperSamples(days*day+30*time.Millisecond), "%d days", days)
	}
}

func TestUnmuteDeadline(t *testing.T) {
	bin, pids := fakeFFmpeg(t, "exec sleep 100")
	cam, c, _ := dialFakeCamera(t, bin)
	c.backchannelReady = true

	resume := cam.stall(t)

	done := make(chan error, 1)
	go func() {
		media, codec, track := micTrack(core.CodecOpus)
		done <- c.AddTrack(media, codec, track)
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(core.ConnDeadline + 2*time.Second):
		require.Fail(t, "AddTrack is blocked by the camera")
	}
	eventually(t, func() bool { return len(pids()) == 1 }, "encoder not started")

	// the connection is still usable
	resume()
	_, err := c.hap.GetFirstAccessory()
	require.NoError(t, err)
}

func TestMediasDeadline(t *testing.T) {
	cam, c, _ := dialFakeCamera(t, "")
	c.Medias = nil
	resume := cam.stall(t)

	done := make(chan []*core.Media, 1)
	go func() { done <- c.GetMedias() }()
	select {
	case medias := <-done:
		require.Empty(t, medias)
	case <-time.After(core.ConnDeadline + 2*time.Second):
		require.Fail(t, "GetMedias is blocked by the camera")
	}

	// streams asks again for every media of a consumer, this must neither wait
	// nor read the late answer
	start := time.Now()
	require.Empty(t, c.GetMedias())
	resume()
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, c.GetMedias())
	require.Less(t, time.Since(start), time.Second)

	stopped := make(chan struct{})
	go func() {
		_ = c.Stop()
		close(stopped)
	}()
	waitDone(t, stopped)
}

func TestMediasDeadlineReset(t *testing.T) {
	_, c, _ := dialFakeCamera(t, "") // calls GetMedias
	time.Sleep(core.ConnDeadline + 500*time.Millisecond)
	_, err := c.hap.GetFirstAccessory()
	require.NoError(t, err)
}

func TestMicLeavesDuringUnmute(t *testing.T) {
	t.Run("late", func(t *testing.T) {
		bin, pids := fakeFFmpeg(t, "exec sleep 100")
		cam, c, _ := dialFakeCamera(t, bin)
		c.backchannelReady = true

		media, codec, current := micTrack(core.CodecOpus)
		require.NoError(t, c.AddTrack(media, codec, current))

		resume := cam.stall(t)
		media, codec, gone := micTrack(core.CodecOpus)
		done := make(chan error, 1)
		go func() { done <- c.AddTrack(media, codec, gone) }()
		eventually(t, func() bool { return cam.hanging.Load() == 1 }, "no unmute")
		gone.Close()
		resume()

		require.Error(t, <-done)
		require.False(t, gone.HasSenders())
		require.True(t, current.HasSenders())
		require.Len(t, c.Senders, 1)
		require.Len(t, pids(), 1)
		require.True(t, pidExists(pids()[0]))
	})

	t.Run("deferred", func(t *testing.T) {
		bin, pids := fakeFFmpeg(t, "exec sleep 100")
		cam, c, _ := dialFakeCamera(t, bin)

		media, codec, gone := micTrack(core.CodecOpus)
		require.NoError(t, c.AddTrack(media, codec, gone))

		resume := cam.stall(t)
		done := make(chan struct{})
		go func() {
			c.startDeferredBackchannel()
			close(done)
		}()
		eventually(t, func() bool { return cam.hanging.Load() == 1 }, "no unmute")
		gone.Close()
		resume()

		waitDone(t, done)
		require.False(t, gone.HasSenders())
		require.Empty(t, c.Senders)
		require.Empty(t, pids())

		// the next mic is not affected
		media, codec, next := micTrack(core.CodecOpus)
		require.NoError(t, c.AddTrack(media, codec, next))
		require.True(t, next.HasSenders())
		require.Len(t, c.Senders, 1)
	})
}

// the mic can also leave after the unmute, while the previous one is stopped
func TestMicLeavesDuringReplace(t *testing.T) {
	bin, pids := fakeFFmpeg(t, "exec sleep 100")
	c, _ := testClient(t, bin)

	busy, release := make(chan struct{}), make(chan struct{})
	media, codec, old := micTrack(core.CodecOpus)
	sender := core.NewSender(media, codec)
	sender.Handler = func(*rtp.Packet) {
		close(busy)
		<-release
	}
	sender.HandleRTP(old)
	c.backchannelSender, c.Senders = sender, []*core.Sender{sender}
	old.WriteRTP(opusPacket())
	<-busy

	media, codec, gone := micTrack(core.CodecOpus)
	done := make(chan error, 1)
	go func() { done <- c.AddTrack(media, codec, gone) }()
	eventually(t, func() bool { return sender.State() == "closed" }, "previous mic not stopped")
	gone.Close()
	close(release)

	require.Error(t, <-done)
	require.False(t, gone.HasSenders())
	require.Empty(t, c.Senders)
	for _, pid := range pids() {
		require.False(t, pidExists(pid), "encoder still runs")
	}
}

// fakeBoth is the encoder of the mic or the decoder of the camera audio.
const fakeBoth = `case "$*" in *pipe:1) ` + fakeEncoder + `;; esac
` + fakeDecoder

func micPackets(c *Client) uint16 {
	c.backchannelMu.Lock()
	defer c.backchannelMu.Unlock()
	if c.sequencer == nil {
		return 0
	}
	c.sequencer.mu.Lock()
	defer c.sequencer.mu.Unlock()
	return c.sequencer.seq
}

// same order of calls as the reconnect of the streams module
func TestReconnectMovesConsumers(t *testing.T) {
	oldBin, oldPids := fakeFFmpeg(t, fakeBoth)
	c1, send1 := dialCamera(t, oldBin)
	oldDir := os.TempDir()

	track1 := getTrack(t, c1, audioRecv, opusCodec())
	viewer, rec := addViewer(track1)
	media, codec, mic := micTrack(core.CodecOpus)
	require.NoError(t, c1.AddTrack(media, codec, mic))
	start(c1)
	feed(t, send1)
	eventually(t, func() bool { return len(rec.headers()) > 5 }, "no packets from the old camera")
	eventually(t, func() bool { return micPackets(c1) > 5 }, "no packets to the old camera")
	require.Len(t, oldPids(), 2)

	newBin, newPids := fakeFFmpeg(t, fakeBoth)
	c2, send2 := dialCamera(t, newBin)
	track2 := getTrack(t, c2, audioRecv, opusCodec())
	track1.Replace(track2)
	require.NoError(t, c2.AddTrack(media, codec, mic))
	_ = c1.Stop()

	require.Len(t, oldPids(), 2)
	for _, pid := range oldPids() {
		require.False(t, pidExists(pid), "ffmpeg of the old camera still runs")
	}
	files, err := filepath.Glob(filepath.Join(oldDir, "go2rtc-*"))
	require.NoError(t, err)
	require.Empty(t, files)
	require.Empty(t, newPids(), "started before the camera")

	before := len(rec.headers())
	start(c2)
	feed(t, send2)
	eventually(t, func() bool { return len(rec.headers()) > before+5 }, "no packets from the new camera")
	eventually(t, func() bool { return micPackets(c2) > 5 }, "no packets to the new camera")
	require.Len(t, newPids(), 2)
	require.Equal(t, "connected", viewer.State())
	require.True(t, mic.HasSenders())
	require.Len(t, oldPids(), 2)
}

func TestStopDuringStart(t *testing.T) {
	bin, pids := fakeFFmpeg(t, "exec sleep 100")

	var clients []*Client
	var sends []func(*rtp.Packet)
	for i := 0; i < 10; i++ {
		c, send := dialCamera(t, bin)
		addViewer(getTrack(t, c, audioRecv, opusCodec()))
		media, codec, mic := micTrack(core.CodecOpus)
		require.NoError(t, c.AddTrack(media, codec, mic))
		clients, sends = append(clients, c), append(sends, send)
	}

	var started []<-chan error
	for i, c := range clients {
		feed(t, sends[i])
		started = append(started, start(c))
		time.Sleep(time.Duration(i) * 3 * time.Millisecond)
		_ = c.Stop()
	}

	timeout := time.After(core.ConnDeadline + 2*time.Second)
	for i, done := range started {
		select {
		case <-done:
		case <-timeout:
			require.Fail(t, "Start still runs", "client %d", i)
		}
	}

	t.Logf("%d ffmpeg processes were started", len(pids()))
	for _, pid := range pids() {
		require.False(t, pidExists(pid), "ffmpeg still runs")
	}
	files, err := filepath.Glob(filepath.Join(os.TempDir(), "go2rtc-*"))
	require.NoError(t, err)
	require.Empty(t, files)
	for _, c := range clients {
		require.Nil(t, c.srtp.GetSession(2), "audio session left")
		require.Nil(t, c.srtp.GetSession(3), "video session left")
	}
}
