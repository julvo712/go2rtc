package homekit

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/pion/rtp"
)

const backchannelQueueSize = 100

type backchannelTiming struct {
	idle  time.Duration // without packets until the encoder is stopped
	flush time.Duration // from encoder start until it listens on its port
	retry time.Duration // min time between two starts of a crashing encoder
}

var defaultBackchannelTiming = backchannelTiming{
	idle:  audioIdleTimeout,
	flush: 300 * time.Millisecond,
	retry: time.Second,
}

// backchannelPipeline transcodes Opus RTP packets (from WebRTC) to AAC-ELD RTP
// packets for the HomeKit camera.
//
// Uses libfdk_aac with -latm 1 (LOAS transport, required for AAC-ELD) and
// -f latm muxer (passes through LOAS frames from the encoder). The Go side
// parses LOAS frames, extracts raw AAC access units and wraps them in RFC 3640.
//
// The encoder only runs while there is input: it is stopped after an idle time
// and started again by the next packet.
type backchannelPipeline struct {
	encoder    *eldEncoder
	sampleRate uint32
	timing     backchannelTiming
	sequencer  *rtpSequencer
	write      func(packet *rtp.Packet)

	input     chan *rtp.Packet
	quit      chan struct{}
	quitOnce  sync.Once
	done      chan struct{}
	lastStart time.Time

	// state of the running encoder, only used by the run goroutine
	proc       *ffmpegProc
	readerDone chan struct{}
	sdpFile    string
	conn       net.Conn // Opus RTP to the encoder
	flush      <-chan time.Time
	ready      bool
	queue      []*rtp.Packet
	seq        uint16
}

// cachedELDEncoder is the result of findELDEncoder(), cached after first probe
// to avoid spawning 3+ ffmpeg test processes on every backchannel start.
var (
	cachedELDEncoder     string
	cachedELDEncoderOnce sync.Once
)

// cachedELDOptions caches probe results for -frame_length and -eld_sbr
var (
	cachedFrameLength bool
	cachedEldSbr      bool
	cachedOptionsOnce sync.Once
)

func findELDEncoder() string {
	cachedELDEncoderOnce.Do(func() {
		for _, bin := range []string{
			"/usr/local/bin/ffmpeg-homebridge",
			"/usr/local/bin/ffmpeg-fdk",
			"ffmpeg-fdk",
			"ffmpeg",
		} {
			testCmd := exec.Command(bin,
				"-hide_banner", "-loglevel", "error",
				"-f", "lavfi", "-i", "sine=frequency=440:duration=0.1",
				"-c:a", "libfdk_aac", "-profile:a", "aac_eld",
				"-ar", "16000", "-ac", "1",
				"-f", "latm", os.DevNull)
			if err := testCmd.Run(); err == nil {
				cachedELDEncoder = bin
				return
			}
		}
	})
	return cachedELDEncoder
}

// testELDOption tests if an ffmpeg binary supports a specific libfdk_aac option.
func testELDOption(bin string, extraArgs ...string) bool {
	args := []string{
		"-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=0.1",
		"-c:a", "libfdk_aac", "-profile:a", "aac_eld",
	}
	args = append(args, extraArgs...)
	args = append(args, "-ar", "16000", "-ac", "1", "-f", "latm", os.DevNull)

	testCmd := exec.Command(bin, args...)
	return testCmd.Run() == nil
}

// probeELDOptions probes -frame_length 480 and -eld_sbr 1 support once and caches.
func probeELDOptions(bin string) (frameLength, eldSbr bool) {
	cachedOptionsOnce.Do(func() {
		cachedFrameLength = testELDOption(bin, "-frame_length", "480")
		cachedEldSbr = testELDOption(bin, "-eld_sbr", "1")
	})
	return cachedFrameLength, cachedEldSbr
}

// eldEncoder is an ffmpeg binary with libfdk_aac and its supported options.
type eldEncoder struct {
	bin         string
	frameLength bool
	eldSbr      bool
}

func probeELDEncoder() (*eldEncoder, error) {
	bin := findELDEncoder()
	if bin == "" {
		return nil, errors.New("no ffmpeg with libfdk_aac found")
	}
	frameLength, eldSbr := probeELDOptions(bin)
	return &eldEncoder{bin: bin, frameLength: frameLength, eldSbr: eldSbr}, nil
}

// step returns the samples per AAC-ELD frame. They do not depend on the rate.
func (e *eldEncoder) step() uint32 {
	if e.frameLength {
		return 480
	}
	return 512
}

// args for encoding the SDP input to AAC-ELD via LOAS.
//
// -latm 1 is required: without it, FDK-AAC defaults to ADTS transport which
// only supports AAC-LC. The -f latm muxer detects LOAS in the encoder output
// and passes it through unchanged.
//
// -listen_timeout: by default the sdp demuxer exits after some seconds without
// packets, but idle handling is up to the pipeline.
func (e *eldEncoder) args(sdpFile string, sampleRate uint32) []string {
	args := []string{
		"-hide_banner", "-loglevel", "error",
		"-protocol_whitelist", "file,rtp,udp",
		"-listen_timeout", "3600",
		"-f", "sdp", "-i", sdpFile,
		"-c:a", "libfdk_aac", "-profile:a", "aac_eld",
		"-latm", "1",
	}
	if e.frameLength {
		args = append(args, "-frame_length", "480")
	}
	if e.eldSbr && sampleRate > 8000 { // FDK-AAC refuses SBR at 8 kHz
		args = append(args, "-eld_sbr", "1")
	}
	return append(args,
		"-ar", strconv.Itoa(int(sampleRate)), "-ac", "1", "-b:a", "24k",
		"-f", "latm", "pipe:1")
}

// startBackchannelPipeline starts the encoder right away, so it is warm when
// the first packet arrives. The write func gets the numbered AAC-ELD packets.
func startBackchannelPipeline(
	encoder *eldEncoder, sampleRate uint32, timing backchannelTiming,
	sequencer *rtpSequencer, write func(packet *rtp.Packet),
) (*backchannelPipeline, error) {
	p := &backchannelPipeline{
		encoder:    encoder,
		sampleRate: sampleRate,
		timing:     timing,
		sequencer:  sequencer,
		write:      write,
		input:      make(chan *rtp.Packet),
		quit:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	if err := p.startEncoder(); err != nil {
		return nil, fmt.Errorf("backchannel: %w", err)
	}
	go p.run()
	return p, nil
}

// WriteRTP passes an Opus packet to the encoder.
func (p *backchannelPipeline) WriteRTP(packet *rtp.Packet) {
	select {
	case p.input <- packet:
	case <-p.quit:
	}
}

// Close returns after the last packet was sent and the encoder is gone.
func (p *backchannelPipeline) Close() {
	p.quitOnce.Do(func() { close(p.quit) })
	<-p.done
}

func (p *backchannelPipeline) run() {
	defer close(p.done)
	defer p.stopEncoder()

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

		case <-p.flush:
			p.flush = nil
			p.ready = true
			for _, packet := range p.queue {
				p.sendToEncoder(packet)
			}
			p.queue = nil

		case <-exited:
			log.Printf("[backchannel] encoder exited unexpectedly: %v", p.proc.err)
			p.stopEncoder()

		case <-idle.C:
			if p.proc != nil {
				log.Printf("[backchannel] no input, encoder stopped")
				p.stopEncoder()
			}
			p.lastStart = time.Time{} // not a crash, no delay for the next start
		}
	}
}

func (p *backchannelPipeline) handlePacket(packet *rtp.Packet) {
	if p.ready {
		p.sendToEncoder(packet)
		return
	}

	if p.proc == nil {
		// Packets during a crash backoff are dropped. Played later, they would
		// delay everything after them.
		if time.Since(p.lastStart) < p.timing.retry {
			return
		}
		if err := p.startEncoder(); err != nil {
			log.Printf("[backchannel] encoder start failed: %v", err)
			return
		}
	}

	if len(p.queue) == backchannelQueueSize {
		p.queue = p.queue[1:]
	}
	p.queue = append(p.queue, packet)
}

func (p *backchannelPipeline) sendToEncoder(packet *rtp.Packet) {
	clone := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    111,
			SequenceNumber: p.seq,
			Timestamp:      packet.Timestamp,
			SSRC:           0x12345678,
			Marker:         packet.Marker,
		},
		Payload: packet.Payload,
	}
	p.seq++

	if b, err := clone.Marshal(); err == nil {
		_, _ = p.conn.Write(b)
	}
}

func (p *backchannelPipeline) startEncoder() error {
	p.lastStart = time.Now()

	// a new port for every start, because an old one can be taken meanwhile
	port, err := freeRTPPort()
	if err != nil {
		return err
	}

	sdpFile, err := writeOpusSDP(port)
	if err != nil {
		return err
	}

	conn, err := net.Dial("udp4", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		_ = os.Remove(sdpFile)
		return err
	}

	proc, err := startFFmpeg("backchannel", p.encoder.bin, p.encoder.args(sdpFile, p.sampleRate))
	if err != nil {
		_ = conn.Close()
		_ = os.Remove(sdpFile)
		return err
	}

	p.proc = proc
	p.sdpFile = sdpFile
	p.conn = conn
	p.flush = time.After(p.timing.flush)
	p.readerDone = make(chan struct{})
	go func(done chan struct{}) {
		p.readLOASAndSend(proc.Stdout())
		close(done)
	}(p.readerDone)

	return nil
}

func (p *backchannelPipeline) stopEncoder() {
	if p.proc == nil {
		return
	}
	p.proc.Close()
	<-p.readerDone
	_ = p.conn.Close()
	_ = os.Remove(p.sdpFile)

	p.proc = nil
	p.flush = nil
	p.ready = false
	p.queue = nil
}

// freeRTPPort returns a port that is free together with the next one, because
// ffmpeg also opens a socket for RTCP. Both are closed again for ffmpeg.
func freeRTPPort() (port int, err error) {
	for i := 0; i < 10; i++ {
		var rtpConn, rtcpConn *net.UDPConn
		if rtpConn, err = net.ListenUDP("udp4", nil); err != nil {
			return 0, err
		}
		port = rtpConn.LocalAddr().(*net.UDPAddr).Port
		rtcpConn, err = net.ListenUDP("udp4", &net.UDPAddr{Port: port + 1})
		_ = rtpConn.Close()
		if err == nil {
			_ = rtcpConn.Close()
			return port, nil
		}
	}
	return 0, err
}

func writeOpusSDP(port int) (name string, err error) {
	f, err := os.CreateTemp("", "go2rtc-backchannel-*.sdp")
	if err != nil {
		return "", err
	}
	_, err = fmt.Fprintf(f,
		"v=0\r\n"+
			"o=- 0 0 IN IP4 127.0.0.1\r\n"+
			"s=backchannel\r\n"+
			"c=IN IP4 127.0.0.1\r\n"+
			"t=0 0\r\n"+
			"m=audio %d RTP/AVP 111\r\n"+
			"a=rtpmap:111 opus/48000/2\r\n",
		port,
	)
	_ = f.Close()
	if err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// readLOASAndSend reads LOAS frames from the encoder until its stdout ends,
// extracts raw AAC-ELD frames, wraps them in RFC 3640 and sends them.
func (p *backchannelPipeline) readLOASAndSend(stdout io.Reader) {
	r := bufio.NewReaderSize(stdout, 4096)

	for {
		// Find LOAS sync word: 0x56, then byte with top 3 bits = 111
		b0, err := r.ReadByte()
		if err != nil {
			return
		}
		if b0 != 0x56 {
			continue
		}

		b1, err := r.ReadByte()
		if err != nil {
			return
		}
		if b1&0xE0 != 0xE0 {
			_ = r.UnreadByte()
			continue
		}

		b2, err := r.ReadByte()
		if err != nil {
			return
		}

		// Frame length from 13 bits: 5 bits from b1 + 8 bits from b2
		frameLen := int(b1&0x1F)<<8 | int(b2)
		if frameLen == 0 || frameLen > 8192 {
			continue
		}

		// Read AudioMuxElement
		ameBuf := make([]byte, frameLen)
		if _, err = io.ReadFull(r, ameBuf); err != nil {
			return
		}

		// Parse AudioMuxElement to extract raw AAC frame
		aacFrame := extractAACFromAME(ameBuf)
		if aacFrame == nil {
			continue
		}

		// Wrap in RFC 3640 format (single AU)
		payload := make([]byte, 4+len(aacFrame))
		payload[0] = 0x00
		payload[1] = 0x10 // 16 bits of AU headers
		payload[2] = byte((len(aacFrame) << 3) >> 8)
		payload[3] = byte((len(aacFrame) << 3) & 0xFF)
		copy(payload[4:], aacFrame)

		seq, ts := p.sequencer.Next(time.Now())
		p.write(&rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				Marker:         true,
				SequenceNumber: seq,
				Timestamp:      ts,
			},
			Payload: payload,
		})
	}
}

// extractAACFromAME extracts the raw AAC frame from an AudioMuxElement.
// With useSameStreamMux=0 a StreamMuxConfig comes before the payload. FDK-AAC
// repeats it in every 10th frame.
func extractAACFromAME(data []byte) []byte {
	if len(data) == 0 {
		return nil
	}

	offset := 1
	if data[0]&0x80 == 0 {
		if offset = skipStreamMuxConfig(data, offset); offset < 0 {
			return nil
		}
	}
	return extractPayloadFromBitOffset(data, offset)
}

// skipStreamMuxConfig returns the bit offset after the StreamMuxConfig
// (ISO 14496-3, 1.7.3), or -1 if it is not like the one of our encoder:
// a single AAC-ELD layer with one or two channels.
func skipStreamMuxConfig(data []byte, offset int) int {
	read := func(n int) int {
		v := readBits(data, offset, n)
		offset += n
		return v
	}

	// audioMuxVersion=0, allStreamsSameTimeFraming=1, numSubFrames=0,
	// numProgram=0, numLayer=0
	if read(1+1+6+4+3) != 1<<13 {
		return -1
	}

	// AudioSpecificConfig
	if read(5) != 31 || read(6) != aac.TypeAACELD-32 {
		return -1
	}
	if read(4) == 15 {
		read(24) // samplingFrequency
	}
	if channels := read(4); channels != 1 && channels != 2 {
		return -1
	}

	// ELDSpecificConfig
	read(1 + 3)       // frameLengthFlag, resilience flags
	if read(1) == 1 { // ldSbrPresentFlag
		read(1 + 1)             // ldSbrSamplingRate, ldSbrCrcFlag
		read(1 + 4 + 4 + 3 + 2) // sbr_header
		extra1, extra2 := read(1), read(1)
		if extra1 == 1 {
			read(2 + 1 + 2)
		}
		if extra2 == 1 {
			read(2 + 2 + 1 + 1)
		}
	}
	if read(4) != 0 { // eldExtType=ELDEXT_TERM
		return -1
	}
	if read(2) != 0 { // epConfig
		return -1
	}

	if read(3) != 0 { // frameLengthType
		return -1
	}
	read(8)                           // latmBufferFullness
	if read(1) != 0 || read(1) != 0 { // otherDataPresent, crcCheckPresent
		return -1
	}
	return offset
}

// extractPayloadFromBitOffset reads PayloadLengthInfo starting at the given
// bit offset in data, then returns the AAC payload bytes.
func extractPayloadFromBitOffset(data []byte, bitOffset int) []byte {
	payloadLen := 0
	for {
		if bitOffset+8 > len(data)*8 {
			return nil
		}
		val := readBits(data, bitOffset, 8)
		bitOffset += 8
		payloadLen += val
		if val != 255 {
			break
		}
	}

	byteOffset := bitOffset / 8
	bitRemainder := bitOffset % 8

	if bitRemainder == 0 {
		if byteOffset+payloadLen > len(data) {
			return nil
		}
		return data[byteOffset : byteOffset+payloadLen]
	}

	if byteOffset+payloadLen+1 > len(data) {
		return nil
	}
	result := make([]byte, payloadLen)
	for i := 0; i < payloadLen; i++ {
		result[i] = byte(readBits(data, bitOffset+i*8, 8))
	}
	return result
}

func readBits(data []byte, bitOffset, n int) int {
	val := 0
	for i := 0; i < n; i++ {
		byteIdx := (bitOffset + i) / 8
		bitIdx := 7 - (bitOffset+i)%8
		if byteIdx < len(data) {
			val = (val << 1) | ((int(data[byteIdx]) >> bitIdx) & 1)
		}
	}
	return val
}
