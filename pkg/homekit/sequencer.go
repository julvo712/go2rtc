package homekit

import (
	"sync"
	"time"
)

const rtpSequencerGap = 200 * time.Millisecond

// rtpSequencer numbers the outgoing RTP packets of one SRTP session. It has to
// outlive the encoder, otherwise the receiver's replay protection drops
// everything after a restart.
type rtpSequencer struct {
	mu        sync.Mutex
	step      uint32
	clockRate uint32
	last      time.Time
	seq       uint16
	ts        uint32
}

func newRTPSequencer(step, clockRate uint32) *rtpSequencer {
	return &rtpSequencer{step: step, clockRate: clockRate}
}

func (s *rtpSequencer) Next(now time.Time) (seq uint16, ts uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.last.IsZero() {
		s.seq++

		advance := s.step
		if elapsed := now.Sub(s.last); elapsed >= rtpSequencerGap {
			// seconds and remainder apart, elapsed*clockRate overflows after some days
			rate := uint64(s.clockRate)
			samples := uint64(elapsed/time.Second)*rate + uint64(elapsed%time.Second)*rate/uint64(time.Second)
			advance = max(s.step, uint32(samples-samples%uint64(s.step)))
		}
		s.ts += advance
	}
	s.last = now

	return s.seq, s.ts
}
