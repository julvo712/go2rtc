package homekit

import (
	"sync"
	"time"
)

const (
	rtpSequencerGap = 200 * time.Millisecond

	// Twice the burst of an ffmpeg start (0.5 s), so only a source that is
	// permanently faster than the wall clock can reach it.
	rtpSequencerMaxLead = time.Second
)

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

func (s *rtpSequencer) SetStep(step uint32) {
	s.mu.Lock()
	s.step = step
	s.mu.Unlock()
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
//
// If ok is false, the packet has to be dropped: the source is too far ahead of
// the wall clock. Every drop takes one frame off its lead.
func (s *rtpSequencer) Follow(now time.Time, step uint32) (seq uint16, ts uint32, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.last.IsZero() {
		s.base = now
	} else {
		elapsed := now.Sub(s.base)
		limit := s.samples(elapsed + rtpSequencerMaxLead)

		next := s.ts + uint64(step)
		if step == 0 || step > s.clockRate {
			next = max(s.ts+uint64(s.step), s.samples(elapsed))
		} else if next > limit {
			next = s.ts + uint64(s.step) // without the jump
		}
		if next > limit {
			return 0, 0, false
		}

		s.seq++
		s.ts = next
	}
	s.last = now

	return s.seq, uint32(s.ts), true
}

// samples returns the duration in samples, rounded down to whole frames.
func (s *rtpSequencer) samples(d time.Duration) uint64 {
	// seconds and remainder apart, d*clockRate overflows after some days
	rate := uint64(s.clockRate)
	n := uint64(d/time.Second)*rate + uint64(d%time.Second)*rate/uint64(time.Second)
	return n - n%uint64(s.step)
}
