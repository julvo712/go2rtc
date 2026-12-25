package hap

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// encPair returns a client and the accessory side of the same encrypted
// connection. raw is the accessory TCP conn, for writing broken frames.
func encPair(t *testing.T) (client *Client, acc *Conn, raw net.Conn) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	conn, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	raw, err = ln.Accept()
	require.NoError(t, err)

	key := make([]byte, 32)
	c1, err := NewConn(conn, bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn)), key, true)
	require.NoError(t, err)
	acc, err = NewConn(raw, bufio.NewReadWriter(bufio.NewReader(raw), bufio.NewWriter(raw)), key, false)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = conn.Close()
		_ = raw.Close()
	})

	return &Client{DeviceAddress: "example.com", Conn: c1, reader: bufio.NewReader(c1)}, acc, raw
}

// serve answers every request with the raw response from the handler
func serve(conn net.Conn, handler func(req *http.Request) string) {
	r := bufio.NewReader(conn)
	for {
		req, err := http.ReadRequest(r)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		if _, err = io.WriteString(conn, handler(req)); err != nil {
			return
		}
	}
}

func jsonResponse(status, body string) string {
	return fmt.Sprintf("HTTP/1.1 %s\r\nContent-Length: %d\r\n\r\n%s", status, len(body), body)
}

// within fails the test when f panics or doesn't return in time
func within(t *testing.T, timeout time.Duration, f func() error) error {
	t.Helper()

	type result struct {
		err   error
		panic any
	}
	done := make(chan result, 1)
	go func() {
		var res result
		defer func() {
			res.panic = recover()
			done <- res
		}()
		res.err = f()
	}()

	select {
	case res := <-done:
		require.Nil(t, res.panic, "panic")
		return res.err
	case <-time.After(timeout):
		require.FailNow(t, "timeout")
		return nil
	}
}

func TestConnReadBrokenFrame(t *testing.T) {
	c, _, raw := encPair(t)

	_, err := raw.Write([]byte{0xE5, 0xC6})
	require.NoError(t, err)
	require.NoError(t, raw.Close())

	err = within(t, 2*time.Second, func() error {
		_, err := ReadResponse(c.reader, nil)
		return err
	})
	require.Error(t, err)
}

func TestConnReadOversize(t *testing.T) {
	c, _, raw := encPair(t)

	const size = packetSizeMax + 1
	_, err := raw.Write(append([]byte{size & 0xFF, size >> 8}, make([]byte, size+Overhead)...))
	require.NoError(t, err)

	var n int
	err = within(t, 2*time.Second, func() (err error) {
		n, err = c.Conn.Read(make([]byte, 4096))
		return
	})
	require.Error(t, err)
	require.Zero(t, n)
}

func TestEventsReaderStart(t *testing.T) {
	for i := 0; i < 500; i++ {
		c, acc, _ := encPair(t)
		go serve(acc, func(req *http.Request) string {
			if req.Method == "PUT" {
				return "HTTP/1.1 204 No Content\r\n\r\n"
			}
			return jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":5,"value":null}]}`)
		})

		c.StartEventsReader()
		c.StartEventsReader() // should be no-op

		err := within(t, 2*time.Second, func() error {
			if err := c.SubscribeEvent(5); err != nil {
				return err
			}
			return c.Ping("1.5", time.Second)
		})
		require.NoError(t, err, "connection %d", i)
		require.NoError(t, c.Close())
	}
}

func TestSubscribeRejected(t *testing.T) {
	tests := []struct {
		name     string
		response string
		err      bool
	}{
		{"rejected", jsonResponse("207 Multi-Status", `{"characteristics":[{"aid":1,"iid":5,"status":-70406}]}`), true},
		{"accepted", jsonResponse("207 Multi-Status", `{"characteristics":[{"aid":1,"iid":5,"status":0}]}`), false},
		{"no content", "HTTP/1.1 204 No Content\r\n\r\n", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c, acc, _ := encPair(t)
			go serve(acc, func(*http.Request) string { return test.response })
			c.StartEventsReader()

			err := within(t, 2*time.Second, func() error { return c.SubscribeEvent(5) })
			if test.err {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPingTimeout(t *testing.T) {
	c, _, _ := encPair(t)
	c.StartEventsReader()

	err := within(t, time.Second, func() error { return c.Ping("1.5", 200*time.Millisecond) })
	require.Error(t, err)
}

func TestPingClearsDeadline(t *testing.T) {
	c, acc, _ := encPair(t)
	go serve(acc, func(*http.Request) string {
		return jsonResponse("200 OK", `{"characteristics":[]}`)
	})
	c.StartEventsReader()

	require.NoError(t, within(t, 2*time.Second, func() error { return c.Ping("1.5", 200*time.Millisecond) }))
	time.Sleep(300 * time.Millisecond)
	require.NoError(t, within(t, 2*time.Second, func() error { return c.Ping("1.5", 200*time.Millisecond) }))
}

func TestEventState(t *testing.T) {
	tests := []struct {
		name          string
		response      string
		active, known bool
	}{
		{"subscribed", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":5,"value":null,"ev":true}]}`), true, true},
		{"not subscribed", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":5,"value":null,"ev":false}]}`), false, true},
		{"multi status", jsonResponse("207 Multi-Status", `{"characteristics":[{"aid":1,"iid":5,"status":0,"ev":true}]}`), true, true},
		{"not reported", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":5,"value":null}]}`), false, false},
		{"other characteristic", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":6,"ev":false}]}`), false, false},
		{"malformed subscribed", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":5,"value":null},"ev":true]}`), true, true},
		{"malformed not subscribed", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":5,"value":null},"ev":false]}`), false, true},
		{"malformed other characteristic", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":55,"value":null},"ev":false]}`), false, false},
		{"malformed ambiguous", jsonResponse("200 OK", `{"characteristics":[{"aid":1,"iid":5},"ev":true,{"aid":1,"iid":6},"ev":false]}`), false, false},
		{"rejected", jsonResponse("400 Bad Request", `{"status":-70410}`), false, false},
		{"no json", jsonResponse("200 OK", "oops"), false, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c, acc, _ := encPair(t)
			uri := make(chan string, 1)
			go serve(acc, func(req *http.Request) string {
				uri <- req.RequestURI
				return test.response
			})
			c.StartEventsReader()

			var active, known bool
			require.NoError(t, within(t, 2*time.Second, func() (err error) {
				active, known, err = c.EventState(5, time.Second)
				return
			}))
			require.Equal(t, test.active, active)
			require.Equal(t, test.known, known)
			require.Contains(t, <-uri, "id=1.5&ev=1")
		})
	}
}

func TestEventStateTimeout(t *testing.T) {
	c, _, _ := encPair(t)
	c.StartEventsReader()

	require.Error(t, within(t, time.Second, func() error {
		_, _, err := c.EventState(5, 200*time.Millisecond)
		return err
	}))
}

func TestEventStateClearsDeadline(t *testing.T) {
	// also after a rejected request, because the connection stays in use
	for _, status := range []string{"200 OK", "400 Bad Request"} {
		c, acc, _ := encPair(t)
		go serve(acc, func(*http.Request) string { return jsonResponse(status, `{}`) })
		c.StartEventsReader()

		for i := 0; i < 2; i++ {
			require.NoError(t, within(t, 2*time.Second, func() error {
				_, _, err := c.EventState(5, 200*time.Millisecond)
				return err
			}), status)
			time.Sleep(300 * time.Millisecond)
		}
	}
}

func TestDoAfterClose(t *testing.T) {
	// the accessory closes the conn while the client waits for the response
	for i := 0; i < 50; i++ {
		c, acc, _ := encPair(t)
		go func() {
			_, _ = http.ReadRequest(bufio.NewReader(acc))
			_ = acc.Close()
		}()
		c.StartEventsReader()

		for j := 0; j < 2; j++ {
			err := within(t, 2*time.Second, func() error {
				_, err := c.GetCharacters("1.5")
				return err
			})
			require.Error(t, err)
		}
	}
}

func dialURL(ln net.Listener, devicePrivate []byte) string {
	return fmt.Sprintf(
		"homekit://%s?device_id=test&device_public=%s&client_id=client&client_private=%s",
		ln.Addr(), hex.EncodeToString(devicePrivate[32:]), hex.EncodeToString(GenerateKey()),
	)
}

func TestDial(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	srv := &Server{DeviceID: "test", DevicePrivate: GenerateKey()}
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
		req, err := http.ReadRequest(rw.Reader)
		if err != nil {
			return
		}
		_, key, err := srv.PairVerify(req, rw)
		if err != nil {
			return
		}
		acc, _ := NewConn(conn, rw, key, false)
		serve(acc, func(*http.Request) string {
			return jsonResponse("200 OK", `{"characteristics":[]}`)
		})
	}()

	err = within(t, 30*time.Second, func() error {
		c, err := Dial(dialURL(ln, srv.DevicePrivate))
		if err != nil {
			return err
		}
		defer c.Close()
		_, err = c.GetCharacters("1.5")
		return err
	})
	require.NoError(t, err)
}

func TestDialErrorClosesConn(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	closed := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		r := bufio.NewReader(conn)
		req, err := http.ReadRequest(r)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		_, _ = io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, err = r.ReadByte()
		closed <- err
	}()

	err = within(t, 30*time.Second, func() error {
		_, err := Dial(dialURL(ln, GenerateKey()))
		return err
	})
	require.Error(t, err)
	require.ErrorIs(t, <-closed, io.EOF)
}

func TestReadResponseTruncatedBody(t *testing.T) {
	read := func(c *Client) error {
		return within(t, 2*time.Second, func() error {
			res, err := ReadResponse(c.reader, nil)
			if err != nil {
				return err
			}
			_, err = io.ReadAll(res.Body)
			return err
		})
	}

	t.Run("short body", func(t *testing.T) {
		c, acc, raw := encPair(t)
		_, err := io.WriteString(acc, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort")
		require.NoError(t, err)
		require.NoError(t, raw.Close())
		require.Error(t, read(c))
	})

	t.Run("cut frame", func(t *testing.T) {
		c, _, raw := encPair(t)
		// valid length, but the frame is cut off by the close
		_, err := raw.Write(append([]byte{0x20, 0x00}, make([]byte, 5)...))
		require.NoError(t, err)
		require.NoError(t, raw.Close())
		require.Error(t, read(c))
	})
}

func TestDoneOnClose(t *testing.T) {
	c, _, raw := encPair(t)
	c.StartEventsReader()

	select {
	case <-c.Done():
		t.Fatal("done before close")
	case <-time.After(50 * time.Millisecond):
	}

	require.NoError(t, raw.Close())

	select {
	case <-c.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("done not closed after connection close")
	}
}

func TestErrAfterDone(t *testing.T) {
	t.Run("eof", func(t *testing.T) {
		c, _, raw := encPair(t)
		c.StartEventsReader()
		require.NoError(t, raw.Close())
		<-c.Done()
		require.ErrorIs(t, c.Err(), io.EOF)
	})

	t.Run("oversize", func(t *testing.T) {
		c, _, raw := encPair(t)
		c.StartEventsReader()
		const size = packetSizeMax + 1
		_, err := raw.Write(append([]byte{size & 0xFF, size >> 8}, make([]byte, size+Overhead)...))
		require.NoError(t, err)
		<-c.Done()
		require.Error(t, c.Err())
		require.NotErrorIs(t, c.Err(), io.EOF)
	})
}

func TestDialMalformedURLNotQuoted(t *testing.T) {
	_, err := Dial("homekit://host:xx/?client_private=SECRET")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "SECRET")
}
