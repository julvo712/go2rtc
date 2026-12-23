package homekit

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/srtp"
	"github.com/pion/rtp"
	psrtp "github.com/pion/srtp/v3"
	"github.com/stretchr/testify/require"
)

func TestSequencerContinuous(t *testing.T) {
	s := newRTPSequencer(480, 16000)
	now := time.Unix(1000, 0)

	// jitter below the gap threshold must not leak into the timestamp
	for i, d := range []time.Duration{0, 30, 5, 70, 199, 30} {
		now = now.Add(d * time.Millisecond)
		seq, ts := s.Next(now)
		require.Equal(t, uint16(i), seq)
		require.Equal(t, uint32(i*480), ts)
	}
}

func TestSequencerGap(t *testing.T) {
	for _, tc := range []struct {
		name      string
		clockRate uint32
		gap       time.Duration
		advance   uint32
	}{
		{"threshold", 16000, 200 * time.Millisecond, 2880}, // 3200 samples
		{"10s 16kHz", 16000, 10 * time.Second, 159840},     // 160000 samples
		{"10s 24kHz", 24000, 10 * time.Second, 240000},
		{"30 days", 16000, 720 * time.Hour, uint32(uint64(720*3600*16000) / 480 * 480 % (1 << 32))},
		{"less than one step", 1000, 300 * time.Millisecond, 480},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newRTPSequencer(480, tc.clockRate)
			now := time.Unix(1000, 0)
			s.Next(now)

			now = now.Add(tc.gap)
			seq, ts := s.Next(now)
			require.Equal(t, uint16(1), seq)
			require.Equal(t, tc.advance, ts)

			seq, ts = s.Next(now.Add(30 * time.Millisecond))
			require.Equal(t, uint16(2), seq)
			require.Equal(t, tc.advance+480, ts)
		})
	}
}

// every encoder restart is a gap followed by a burst of queued frames
func TestSequencerLeadBounded(t *testing.T) {
	const burst = 10
	s := newRTPSequencer(480, 16000)
	base := time.Unix(1000, 0)
	now := base
	s.Next(now)

	for i := 0; i < 50; i++ {
		now = now.Add(61 * time.Second)
		for j := 0; j < burst; j++ {
			_, ts := s.Next(now)
			lead := int64(ts) - int64(now.Sub(base)/time.Millisecond)*16
			require.LessOrEqual(t, lead, int64(burst*480), "cycle %d", i)
			require.Greater(t, lead, int64(-480), "cycle %d", i)
		}
	}
}

func TestSequencerWrap(t *testing.T) {
	const day = 24 * time.Hour // ts wraps after 74.6 hours

	s := newRTPSequencer(480, 16000)
	base := time.Unix(1000, 0)
	now := base
	_, prev := s.Next(now)
	wraps := 0

	for now.Sub(base) < 21*day {
		now = now.Add(7 * time.Hour)
		for j := 0; j < 10; j++ {
			_, ts := s.Next(now)
			if ts < prev {
				wraps++
			}
			prev = ts

			// signed distance to the wall clock modulo 2^32
			lead := int32(ts - uint32(uint64(now.Sub(base)/time.Second)*16000))
			require.LessOrEqual(t, lead, int32(10*480))
			require.Greater(t, lead, int32(-480))
		}
	}
	require.Equal(t, 6, wraps)
}

func TestSequencerConcurrent(t *testing.T) {
	s := newRTPSequencer(480, 16000)
	now := time.Unix(1000, 0)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				s.Next(now)
			}
		}()
	}
	wg.Wait()

	seq, ts := s.Next(now)
	require.Equal(t, uint16(1000), seq)
	require.Equal(t, uint32(1000*480), ts)
}

// an encoder restart must not trip the receiver's replay protection
func TestSequencerSRTPReplay(t *testing.T) {
	key, salt := make([]byte, 16), make([]byte, 14)

	rx, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer rx.Close()
	port := uint16(rx.LocalAddr().(*net.UDPAddr).Port)

	session := &srtp.Session{
		PayloadType:  110,
		RTCPInterval: time.Hour,
		Local:        &srtp.Endpoint{Addr: "127.0.0.1", MasterKey: key, MasterSalt: salt, SSRC: 1},
		Remote:       &srtp.Endpoint{Addr: "127.0.0.1", Port: port, MasterKey: key, MasterSalt: salt, SSRC: 2},
	}
	server := srtp.NewServer("127.0.0.1:0")
	server.AddSession(session)
	defer server.DelSession(session)

	dec, err := psrtp.CreateContext(key, salt, psrtp.ProtectionProfileAes128CmHmacSha1_80, psrtp.SRTPReplayProtection(64))
	require.NoError(t, err)

	sequencer := newRTPSequencer(480, 16000)
	now := time.Unix(1000, 0)
	buf := make([]byte, 2048)
	accepted := 0

	for run := 0; run < 2; run++ {
		for i := 0; i < 1000; i++ {
			now = now.Add(30 * time.Millisecond)
			seq, ts := sequencer.Next(now)
			_, err = session.WriteRTP(&rtp.Packet{
				Header:  rtp.Header{Version: 2, SequenceNumber: seq, Timestamp: ts},
				Payload: []byte{1, 2, 3},
			})
			require.NoError(t, err)

			require.NoError(t, rx.SetReadDeadline(time.Now().Add(time.Second)))
			n, _, err := rx.ReadFrom(buf)
			require.NoError(t, err)
			if _, err = dec.DecryptRTP(nil, buf[:n], nil); err == nil {
				accepted++
			}
		}
		now = now.Add(10 * time.Second)
	}

	require.Equal(t, 2000, accepted)
}

func TestSequencerFollow(t *testing.T) {
	s := newRTPSequencer(960, 48000)
	begin := time.Now()

	for i, tc := range []struct {
		at   time.Duration
		step uint32
		ts   uint32
	}{
		{0, 0, 0},
		{20 * time.Millisecond, 960, 960},
		{21 * time.Millisecond, 960, 1920},
		{80 * time.Millisecond, 2880, 4800},                 // loss before the source
		{100 * time.Millisecond, 0, 5760},                   // restart, already ahead
		{10 * time.Second, 0, 480000},                       // restart after a pause
		{10*time.Second + 1, 960, 480960},                   // burst
		{20 * time.Second, 480000, 960000},                  // pause without restart
		{20*time.Second + 1, 1<<32 - 960, 960960},           // backwards
		{20*time.Second + 2, 1 << 31, 961920},               // jump
		{20*time.Second + 20*time.Millisecond, 960, 962880}, // goes on
	} {
		seq, ts, ok := s.Follow(begin.Add(tc.at), tc.step)
		require.True(t, ok)
		require.Equal(t, uint16(i), seq)
		require.Equal(t, tc.ts, ts, "packet %d", i)
	}
}

func TestSequencerFollowLeadBounded(t *testing.T) {
	s := newRTPSequencer(960, 48000)
	begin := time.Now()
	now := begin

	// every restart begins with a burst of packets from the start of ffmpeg
	for i := 0; i < 200; i++ {
		var ts uint32
		for j := 0; j < 25; j++ {
			step := uint32(960)
			if j == 0 {
				step = 0
			}
			var ok bool
			_, ts, ok = s.Follow(now, step)
			require.True(t, ok)
		}
		lead := time.Duration(ts)*time.Second/48000 - now.Sub(begin)
		require.LessOrEqual(t, lead, 500*time.Millisecond)
		now = now.Add(time.Second)
	}
}

func TestSequencerFollowFastSource(t *testing.T) {
	for _, tc := range []struct {
		name  string
		every time.Duration
		step  func(i int) uint32
	}{
		{"clock 1% fast", 19800 * time.Microsecond, func(int) uint32 { return 960 }},
		{"forward jumps", 20 * time.Millisecond, func(i int) uint32 {
			if i%50 == 0 {
				return 40000
			}
			return 960
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newRTPSequencer(960, 48000)
			begin := time.Now()
			now := begin

			var last uint32
			var seqs uint16
			dropped := 0
			const packets = 50000
			for i := 1; i <= packets; i++ {
				seq, ts, ok := s.Follow(now, tc.step(i))
				lead := time.Duration(ts)*time.Second/48000 - now.Sub(begin)
				require.LessOrEqual(t, lead, time.Second, "packet %d", i)
				now = now.Add(tc.every)
				if !ok {
					dropped++
					continue
				}
				require.Equal(t, seqs, seq, "gap in the sequence")
				seqs++
				if last != 0 {
					require.GreaterOrEqual(t, ts-last, uint32(960))
				}
				last = ts
			}
			require.Less(t, dropped, packets/90, "more than the drift")
		})
	}
}

func TestSequencerFollowKeepsBursts(t *testing.T) {
	s := newRTPSequencer(960, 48000)
	now := time.Now()

	// a stall of 900 ms, then everything at once
	for i := 0; i < 2000; i++ {
		for j := 0; j < 45; j++ {
			_, _, ok := s.Follow(now, 960)
			require.True(t, ok)
		}
		now = now.Add(900 * time.Millisecond)
	}
}

func TestSequencerSetStep(t *testing.T) {
	s := newRTPSequencer(512, 16000)
	now := time.Now()
	s.Next(now)
	_, ts := s.Next(now)
	require.Equal(t, uint32(512), ts)
	s.SetStep(480)
	_, ts = s.Next(now)
	require.Equal(t, uint32(512+480), ts)
}
