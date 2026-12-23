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
	base      time.Time // first packet, ts 0
	last      time.Time
	seq       uint16
	ts        uint64 // does not wrap, unlike the RTP timestamp
}

func newRTPSequencer(step, clockRate uint32) *rtpSequencer {
	return &rtpSequencer{step: step, clockRate: clockRate}
}

func (s *rtpSequencer) Next(now time.Time) (seq uint16, ts uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.last.IsZero() {
		s.base = now
	} else {
		s.seq++

		next := s.ts + uint64(s.step)
		if now.Sub(s.last) >= rtpSequencerGap {
			// Measured from base, not from the last packet: frames queued during
			// the gap follow as a burst and would add up to a growing lead.
			next = max(next, s.samples(now.Sub(s.base)))
		}
		s.ts = next
	}
	s.last = now

	return s.seq, uint32(s.ts)
}

// Follow is like Next for a source with its own clock. The step is the distance
// to its previous packet. If that is unknown (0) or implausible, because the
// source was restarted or paused, the wall clock fills the gap.
func (s *rtpSequencer) Follow(now time.Time, step uint32) (seq uint16, ts uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.last.IsZero() {
		s.base = now
	} else {
		s.seq++

		if step != 0 && step <= s.clockRate {
			s.ts += uint64(step)
		} else {
			s.ts = max(s.ts+uint64(s.step), s.samples(now.Sub(s.base)))
		}
	}
	s.last = now

	return s.seq, uint32(s.ts)
}

// samples returns the duration in samples, rounded down to whole frames.
func (s *rtpSequencer) samples(d time.Duration) uint64 {
	// seconds and remainder apart, d*clockRate overflows after some days
	rate := uint64(s.clockRate)
	n := uint64(d/time.Second)*rate + uint64(d%time.Second)*rate/uint64(time.Second)
	return n - n%uint64(s.step)
}
