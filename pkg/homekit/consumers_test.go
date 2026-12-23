package homekit

import (
	"sync"
	"testing"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

func TestConsumersJoinAndLeave(t *testing.T) {
	track := core.NewReceiver(audioRecv, opusCodec())
	stays, rec := addViewer(track)

	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-quit:
				return
			default:
				track.WriteRTP(opusPacket())
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 300; j++ {
				viewer, _ := addViewer(track)
				viewer.Close()
			}
		}()
	}
	wg.Wait()

	before := len(rec.headers())
	eventually(t, func() bool { return len(rec.headers()) > before }, "no packets for the remaining viewer")
	close(quit)
	<-done

	require.Equal(t, "connected", stays.State())
	require.True(t, track.HasSenders())
	stays.Close()
	require.False(t, track.HasSenders())
}

func TestReceiverCloseDetachesAllConsumers(t *testing.T) {
	track := core.NewReceiver(audioRecv, opusCodec())
	for i := 0; i < 4; i++ {
		viewer, _ := addViewer(track)
		t.Cleanup(viewer.Close)
	}

	track.Close()
	require.False(t, track.HasSenders())
}
