package homekit

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeFFmpeg writes a shell script that logs its pid on every start, and
// returns the script and a func with all pids so far.
func fakeFFmpeg(t *testing.T, body string) (bin string, pids func() []int) {
	dir := t.TempDir()
	bin = filepath.Join(dir, "ffmpeg")
	pidFile := filepath.Join(dir, "pids")
	script := fmt.Sprintf("#!/bin/sh\necho $$ >> '%s'\n%s\n", pidFile, body)
	require.NoError(t, os.WriteFile(bin, []byte(script), 0o755))

	return bin, func() (pids []int) {
		b, _ := os.ReadFile(pidFile)
		for _, s := range strings.Fields(string(b)) {
			pid, err := strconv.Atoi(s)
			require.NoError(t, err)
			pids = append(pids, pid)
		}
		return
	}
}

// pidExists is also true for a zombie
func pidExists(pid int) bool {
	_, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
	return err == nil
}

func waitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout")
	}
}

func TestFFmpegReaped(t *testing.T) {
	t.Run("close", func(t *testing.T) {
		bin, _ := fakeFFmpeg(t, "exec sleep 100")
		proc, err := startFFmpeg("test", bin, nil)
		require.NoError(t, err)
		pid := proc.cmd.Process.Pid
		require.True(t, pidExists(pid))

		proc.Close()
		waitDone(t, proc.Done())
		require.False(t, pidExists(pid))
		proc.Close()
	})

	t.Run("own exit", func(t *testing.T) {
		bin, _ := fakeFFmpeg(t, "echo out; echo err >&2; exit 3")
		proc, err := startFFmpeg("test", bin, nil)
		require.NoError(t, err)
		pid := proc.cmd.Process.Pid

		waitDone(t, proc.Done())
		require.False(t, pidExists(pid))

		// output written before the exit is still readable
		b, err := io.ReadAll(proc.Stdout())
		require.NoError(t, err)
		require.Equal(t, "out\n", string(b))
		proc.Close()
	})

	t.Run("concurrent close and exit", func(t *testing.T) {
		bin, _ := fakeFFmpeg(t, "exit 0")
		for i := 0; i < 20; i++ {
			proc, err := startFFmpeg("test", bin, nil)
			require.NoError(t, err)

			var wg sync.WaitGroup
			for j := 0; j < 4; j++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					proc.Close()
				}()
			}
			wg.Wait()
			require.False(t, pidExists(proc.cmd.Process.Pid))
		}
	})
}

func TestFFmpegCloseUnblocksReader(t *testing.T) {
	bin, _ := fakeFFmpeg(t, "exec sleep 100")
	proc, err := startFFmpeg("test", bin, nil)
	require.NoError(t, err)

	done := make(chan struct{})
	go func() {
		_, _ = io.ReadAll(proc.Stdout())
		close(done)
	}()
	proc.Close()
	waitDone(t, done)
}

// a line over the scanner limit must not block the process on a full pipe
func TestFFmpegLongStderr(t *testing.T) {
	bin, _ := fakeFFmpeg(t, "head -c 300000 /dev/zero | tr '\\0' x >&2")
	proc, err := startFFmpeg("test", bin, nil)
	require.NoError(t, err)
	defer proc.Close()
	waitDone(t, proc.Done())
	require.NoError(t, proc.err)
}

func TestFFmpegStartError(t *testing.T) {
	_, err := startFFmpeg("test", filepath.Join(t.TempDir(), "missing"), nil)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestLogLimiter(t *testing.T) {
	var l logLimiter
	begin := time.Now()
	require.True(t, l.allow(begin, "a"))
	require.False(t, l.allow(begin.Add(59*time.Second), "a"))
	require.True(t, l.allow(begin.Add(time.Minute), "a"))
	require.True(t, l.allow(begin.Add(61*time.Second), "b"))
	require.True(t, l.allow(begin.Add(62*time.Second), "a"))
}
