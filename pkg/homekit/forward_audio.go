package homekit

import (
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/pion/rtp"
)

const forwardQueueSize = 100

type forwardTiming struct {
	idle  time.Duration // without packets until ffmpeg is stopped
	retry time.Duration // min time between two starts of a crashing ffmpeg
}

var defaultForwardTiming = forwardTiming{
	idle:  audioIdleTimeout,
	retry: time.Second,
}

// forwardAudioPipeline transcodes AAC-ELD RTP packets (from the camera) to Opus
// RTP packets (for WebRTC consumers) via ffmpeg.
//
// It should only get packets while there is a consumer: ffmpeg is started by a
// packet and stopped after an idle time, so both a missing consumer and a
// silent camera stop it.
type forwardAudioPipeline struct {
	probe      func() (*eldEncoder, error)
	configHex  string // AudioSpecificConfig of the camera
	sampleRate uint32
	timing     forwardTiming
	write      func(packet *rtp.Packet)

	input chan *rtp.Packet
	quit  chan struct{}
	done  chan struct{}

	// outlive ffmpeg, so consumers get one continuous stream
	sequencer *rtpSequencer
	ssrc      uint32

	// only used by the run goroutine
	errors     logLimiter
	lastStart  time.Time
	proc       *ffmpegProc
	readerDone chan struct{}
	sdpFile    string
	eldConn    net.Conn     // ELD RTP to ffmpeg
	opusConn   *net.UDPConn // Opus RTP from ffmpeg
}

func startForwardAudioPipeline(
	probe func() (*eldEncoder, error), configHex string, sampleRate uint32,
	timing forwardTiming, write func(packet *rtp.Packet),
) *forwardAudioPipeline {
	p := &forwardAudioPipeline{
		probe:      probe,
		configHex:  configHex,
		sampleRate: sampleRate,
		timing:     timing,
		write:      write,
		input:      make(chan *rtp.Packet, forwardQueueSize),
		quit:       make(chan struct{}),
		done:       make(chan struct{}),
		sequencer:  newRTPSequencer(960, 48000), // 20 ms, the default of libopus
		ssrc:       rand.Uint32(),
	}
	go p.run()
	return p
}

// WriteRTP passes an AAC-ELD packet to ffmpeg. It never blocks, because it runs
// in the SRTP goroutine that also serves the video.
func (p *forwardAudioPipeline) WriteRTP(packet *rtp.Packet) {
	select {
	case p.input <- packet:
	default:
	}
}

// Close must be called once. It returns after ffmpeg is gone.
func (p *forwardAudioPipeline) Close() {
	close(p.quit)
	<-p.done
}

func (p *forwardAudioPipeline) run() {
	defer close(p.done)
	defer p.stopFFmpeg()

	idle := time.NewTimer(p.timing.idle)
	defer idle.Stop()

	for {
		var exited <-chan struct{}
		if p.proc != nil {
			exited = p.proc.Done()
		}

		select {
		case <-p.quit:
			return

		case packet := <-p.input:
			idle.Reset(p.timing.idle)
			p.handlePacket(packet)

		case <-exited:
			// also with exit code 0, the next packet starts it again
			p.errors.Printf("[forward-audio] ffmpeg exited unexpectedly: %v", p.proc.err)
			p.stopFFmpeg()

		case <-idle.C:
			if p.proc != nil {
				log.Printf("[forward-audio] no consumer or no input, ffmpeg stopped")
				p.stopFFmpeg()
			}
			p.lastStart = time.Time{} // not a crash, no delay for the next start
		}
	}
}

func (p *forwardAudioPipeline) handlePacket(packet *rtp.Packet) {
	if p.proc == nil {
		if time.Since(p.lastStart) < p.timing.retry {
			return
		}
		if err := p.startFFmpeg(); err != nil {
			p.errors.Printf("[forward-audio] ffmpeg start failed: %v", err)
			return
		}
	}

	// Packets are lost until ffmpeg listens on its port. Queued, they would be
	// a permanent delay for the consumer.
	if b, err := packet.Marshal(); err == nil {
		_, _ = p.eldConn.Write(b)
	}
}

func (p *forwardAudioPipeline) startFFmpeg() (err error) {
	p.lastStart = time.Now()

	decoder, err := p.probe()
	if err != nil {
		return err
	}

	defer func() {
		if err != nil {
			p.cleanup()
		}
	}()

	// before the search for a free port, so it can't get the same one
	p.opusConn, err = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return err
	}

	port, err := freeRTPPort()
	if err != nil {
		return err
	}
	if p.sdpFile, err = writeELDSDP(port, p.sampleRate, p.configHex); err != nil {
		return err
	}
	if p.eldConn, err = net.Dial("udp4", fmt.Sprintf("127.0.0.1:%d", port)); err != nil {
		return err
	}

	opusPort := p.opusConn.LocalAddr().(*net.UDPAddr).Port
	proc, err := startFFmpeg("forward-audio", decoder.bin, forwardArgs(p.sdpFile, opusPort))
	if err != nil {
		return err
	}

	p.proc = proc
	p.readerDone = make(chan struct{})
	go func(conn *net.UDPConn, done chan struct{}) {
		p.readOpus(conn)
		close(done)
	}(p.opusConn, p.readerDone)

	return nil
}

func (p *forwardAudioPipeline) stopFFmpeg() {
	if p.proc == nil {
		return
	}
	p.proc.Close()
	_ = p.opusConn.Close()
	<-p.readerDone
	p.proc = nil
	p.cleanup()
}

func (p *forwardAudioPipeline) cleanup() {
	if p.opusConn != nil {
		_ = p.opusConn.Close()
		p.opusConn = nil
	}
	if p.eldConn != nil {
		_ = p.eldConn.Close()
		p.eldConn = nil
	}
	if p.sdpFile != "" {
		_ = os.Remove(p.sdpFile)
		p.sdpFile = ""
	}
}

// readOpus passes the packets of one ffmpeg process to the consumers.
func (p *forwardAudioPipeline) readOpus(conn *net.UDPConn) {
	buf := make([]byte, 2048)
	var last uint32
	first := true

	for {
		n, err := conn.Read(buf)
		if err != nil {
			return
		}

		var packet rtp.Packet
		if err = packet.Unmarshal(append([]byte(nil), buf[:n]...)); err != nil {
			continue
		}

		// ffmpeg begins with a random sequence and timestamp on every start
		var step uint32
		if !first {
			step = packet.Timestamp - last
		}
		last = packet.Timestamp
		first = false

		var ok bool
		if packet.SequenceNumber, packet.Timestamp, ok = p.sequencer.Follow(time.Now(), step); !ok {
			continue
		}
		packet.SSRC = p.ssrc
		p.write(&packet)
	}
}

// forwardArgs for decoding the SDP input with libfdk_aac, because the native
// AAC decoder doesn't support Low Delay SBR which HomeKit cameras use.
func forwardArgs(sdpFile string, opusPort int) []string {
	return []string{
		"-hide_banner", "-loglevel", "error",
		"-c:a", "libfdk_aac",
		"-protocol_whitelist", "file,rtp,udp",
		"-listen_timeout", "3600",
		"-f", "sdp", "-i", sdpFile,
		"-c:a", "libopus", "-ar", "48000", "-ac", "2", "-b:a", "64k",
		"-f", "rtp", fmt.Sprintf("rtp://127.0.0.1:%d", opusPort),
	}
}

func writeELDSDP(port int, sampleRate uint32, configHex string) (name string, err error) {
	f, err := os.CreateTemp("", "go2rtc-forward-*.sdp")
	if err != nil {
		return "", err
	}
	_, err = fmt.Fprintf(f,
		"v=0\r\n"+
			"o=- 0 0 IN IP4 127.0.0.1\r\n"+
			"s=forward\r\n"+
			"c=IN IP4 127.0.0.1\r\n"+
			"t=0 0\r\n"+
			"m=audio %d RTP/AVP 110\r\n"+
			"a=rtpmap:110 MPEG4-GENERIC/%d/1\r\n"+
			"a=fmtp:110 %s%s\r\n",
		port, sampleRate, aac.FMTP, configHex,
	)
	_ = f.Close()
	if err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}
