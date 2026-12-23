package homekit

import (
	"bufio"
	"io"
	"log"
	"os"
	"os/exec"
	"time"
)

// audioIdleTimeout - time without input after which an ffmpeg process is
// stopped. The next packet starts it again.
const audioIdleTimeout = 60 * time.Second

// ffmpegProc is a running ffmpeg process. It is always reaped, also when it
// exits on its own. Close has to be called in any case to release stdout.
type ffmpegProc struct {
	cmd    *exec.Cmd
	stdout *os.File
	done   chan struct{}
	err    error // exit status, valid after done
}

// startFFmpeg starts bin and logs its stderr with the name as prefix.
func startFFmpeg(name, bin string, args []string) (*ffmpegProc, error) {
	// own pipe, because Wait closes the one from cmd.StdoutPipe and drops
	// everything that was not read yet
	stdout, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	stderr, stderrW := io.Pipe()

	cmd := exec.Command(bin, args...)
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	cmd.WaitDelay = time.Second

	err = cmd.Start()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdout.Close()
		return nil, err
	}

	p := &ffmpegProc{cmd: cmd, stdout: stdout, done: make(chan struct{})}

	go drainStderr(name, stderr)
	go func() {
		p.err = cmd.Wait()
		_ = stderrW.Close()
		close(p.done)
	}()

	return p, nil
}

// Stdout can be ignored if the process does not write to it.
func (p *ffmpegProc) Stdout() io.Reader {
	return p.stdout
}

// Done is closed after the process has exited and was reaped.
func (p *ffmpegProc) Done() <-chan struct{} {
	return p.done
}

// Close kills the process, waits for it and unblocks a pending stdout read.
func (p *ffmpegProc) Close() {
	_ = p.cmd.Process.Kill()
	<-p.done
	_ = p.stdout.Close()
}

func drainStderr(name string, stderr io.Reader) {
	if stderr == nil {
		return
	}
	scanner := bufio.NewScanner(stderr)
	for scanner.Scan() {
		log.Printf("[%s] ffmpeg: %s", name, scanner.Text())
	}
	// the scanner stops at an overlong line, but the process must not block
	_, _ = io.Copy(io.Discard, stderr)
}
