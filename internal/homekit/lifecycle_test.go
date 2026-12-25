package homekit

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/stretchr/testify/require"
)

const testIID = 9

// runTimeout includes the mDNS lookup before each dial, 4 s without an answer
const runTimeout = 10 * time.Second

// accOpts describes how the fake accessory behaves on one connection
type accOpts struct {
	silent        bool            // never answers anything
	nullBeforeSub bool            // initial state event before the subscribe response
	pings         int             // answered pings, then silent; <0 unlimited
	afterSub      func(*hap.Conn) // runs after the subscribe response
	closeAfterSub time.Duration   // >0 closes the connection that long after subscribing
	eventState    func() bool     // answers the event state query, nil leaves it out
}

type fakeAcc struct {
	t     *testing.T
	ln    net.Listener
	url   string
	conns atomic.Int32
	opts  func(n int) accOpts

	mu  sync.Mutex
	raw []net.Conn
}

func newFakeAcc(t *testing.T, opts func(n int) accOpts) *fakeAcc {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := &hap.Server{DeviceID: "test", DevicePrivate: hap.GenerateKey()}
	f := &fakeAcc{t: t, ln: ln, opts: opts}
	f.url = fmt.Sprintf(
		"homekit://%s?device_id=test&device_public=%s&client_id=client&client_private=%s",
		ln.Addr(), hex.EncodeToString(srv.DevicePrivate[32:]), hex.EncodeToString(hap.GenerateKey()),
	)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.raw = append(f.raw, conn)
			f.mu.Unlock()
			go f.handle(srv, conn, int(f.conns.Add(1)))
		}
	}()

	t.Cleanup(func() {
		_ = ln.Close()
		f.mu.Lock()
		for _, c := range f.raw {
			_ = c.Close()
		}
		f.mu.Unlock()
	})
	return f
}

func eventFrame(body string) string {
	return fmt.Sprintf("EVENT/1.0 200 OK\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
}

func charValue(v string) string {
	return fmt.Sprintf(`{"characteristics":[{"aid":1,"iid":%d,"value":%s}]}`, testIID, v)
}

func (f *fakeAcc) handle(srv *hap.Server, conn net.Conn, n int) {
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	req, err := http.ReadRequest(rw.Reader)
	if err != nil {
		return
	}
	_, key, err := srv.PairVerify(req, rw)
	if err != nil {
		return
	}
	acc, err := hap.NewConn(conn, rw, key, false)
	if err != nil {
		return
	}

	o := f.opts(n)
	pings := o.pings
	r := bufio.NewReader(acc)
	for {
		req, err := http.ReadRequest(r)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, req.Body)
		if o.silent {
			continue
		}

		switch {
		case req.URL.Path == "/accessories":
			body := fmt.Sprintf(`{"accessories":[{"aid":1,"services":[{"iid":8,"type":"121","characteristics":[{"iid":%d,"type":"73","format":"uint8","perms":["pr","ev"]}]}]}]}`, testIID)
			_, _ = io.WriteString(acc, jsonResp(body))
		case req.Method == http.MethodPut:
			if o.nullBeforeSub {
				_, _ = io.WriteString(acc, eventFrame(charValue("null")))
			}
			_, _ = io.WriteString(acc, "HTTP/1.1 204 No Content\r\n\r\n")
			if o.afterSub != nil {
				o.afterSub(acc)
			}
			if o.closeAfterSub > 0 {
				time.AfterFunc(o.closeAfterSub, func() { _ = conn.Close() })
			}
		default: // ping
			if pings == 0 {
				continue
			}
			pings--
			body := charValue("0")
			if o.eventState != nil && req.URL.Query().Get("ev") == "1" {
				body = fmt.Sprintf(`{"characteristics":[{"aid":1,"iid":%d,"value":null,"ev":%t}]}`, testIID, o.eventState())
			}
			_, _ = io.WriteString(acc, jsonResp(body))
		}
	}
}

func jsonResp(body string) string {
	return fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Type: application/hap+json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
}

func newTestDoorbell(t *testing.T, f *fakeAcc, webhook string) *doorbell {
	streams.HandleFunc("homekit", func(string) (core.Producer, error) { return nil, nil })
	name := "lifecycle-" + t.Name()
	_, err := streams.New(name, f.url)
	require.NoError(t, err)
	t.Cleanup(func() { streams.Delete(name) })

	d := newDoorbell("door", name, webhook)
	d.delays = fastDelays
	d.setupTimeout = time.Second
	d.pingInterval = 20 * time.Millisecond
	d.pingTimeout = 200 * time.Millisecond
	d.initialWindow = 100 * time.Millisecond
	return d
}

func runAsync(d *doorbell) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- d.run() }()
	return ch
}

func waitRun(t *testing.T, ch <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(timeout):
		t.Fatal("run did not return")
		return nil
	}
}

func listen(t *testing.T) chan DoorbellEvent {
	ch := make(chan DoorbellEvent, 8)
	addSSEListener(ch)
	t.Cleanup(func() { removeSSEListener(ch) })
	return ch
}

func TestRunNoPhantomPressOnReconnect(t *testing.T) {
	f := newFakeAcc(t, func(int) accOpts {
		return accOpts{pings: -1, nullBeforeSub: true, closeAfterSub: 50 * time.Millisecond}
	})
	var hooks atomic.Int32
	hook := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hooks.Add(1) }))
	defer hook.Close()
	d := newTestDoorbell(t, f, hook.URL)
	ch := listen(t)

	for i := 0; i < 2; i++ {
		// closed by the accessory after subscribing, so both runs subscribed
		require.ErrorContains(t, waitRun(t, runAsync(d), runTimeout), "connection closed")
		time.Sleep(150 * time.Millisecond) // older than the initial state window
	}

	select {
	case ev := <-ch:
		t.Fatalf("phantom press: %+v", ev)
	default:
	}
	require.Zero(t, hooks.Load())
	require.EqualValues(t, 2, f.conns.Load())
}

func TestRunSetupTimeout(t *testing.T) {
	f := newFakeAcc(t, func(int) accOpts { return accOpts{silent: true} })
	d := newTestDoorbell(t, f, "")
	d.setupTimeout = 200 * time.Millisecond

	require.ErrorContains(t, waitRun(t, runAsync(d), runTimeout), "get accessories")
	require.False(t, eventsStatusFor(d).Connected)
}

func TestRunPingAndDeadAccessory(t *testing.T) {
	f := newFakeAcc(t, func(int) accOpts { return accOpts{pings: 3} })
	d := newTestDoorbell(t, f, "")
	d.pingTimeout = 100 * time.Millisecond

	err := waitRun(t, runAsync(d), runTimeout)
	require.ErrorContains(t, err, "keepalive")

	d.mu.Lock()
	require.True(t, d.lastOK.After(d.subscribedAt), "pings must update last_ok")
	lastOK := d.lastOK
	d.mu.Unlock()

	a := eventsStatusAt(d, lastOK.Add(10*time.Second))
	b := eventsStatusAt(d, lastOK.Add(1000*time.Second))
	require.EqualValues(t, 10, a.LastOKAgeS)
	require.EqualValues(t, 1000, b.LastOKAgeS)
}

func TestRunPressReachesWebhook(t *testing.T) {
	f := newFakeAcc(t, func(int) accOpts {
		return accOpts{pings: -1, afterSub: func(c *hap.Conn) {
			_, _ = io.WriteString(c, eventFrame(charValue("0")))
		}}
	})
	got := make(chan map[string]any, 1)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		got <- m
	}))
	defer hook.Close()
	d := newTestDoorbell(t, f, hook.URL)
	ch := listen(t)
	run := runAsync(d)

	select {
	case m := <-got:
		require.Equal(t, d.stream, m["stream"])
		require.Equal(t, "door", m["name"])
		require.Equal(t, "single_press", m["event"])
		require.EqualValues(t, 0, m["value"])
		ts, err := time.Parse(time.RFC3339, m["timestamp"].(string))
		require.NoError(t, err)
		require.WithinDuration(t, time.Now(), ts, 5*time.Second)
	case <-time.After(runTimeout):
		t.Fatal("no webhook call")
	}
	require.Equal(t, "single_press", (<-ch).Event)

	st := eventsStatusFor(d)
	require.True(t, st.Connected)
	require.NotEmpty(t, st.LastPress)
	_ = run
}

func TestRunDetectsClosedConnection(t *testing.T) {
	f := newFakeAcc(t, func(int) accOpts {
		return accOpts{pings: -1, closeAfterSub: 50 * time.Millisecond}
	})
	d := newTestDoorbell(t, f, "")
	d.pingInterval = time.Minute // so only the closed connection can end run

	require.Error(t, waitRun(t, runAsync(d), runTimeout))
}

func eventsStatusFor(d *doorbell) doorbellStatus {
	return eventsStatusAt(d, time.Now())
}

func eventsStatusAt(d *doorbell, now time.Time) doorbellStatus {
	doorbellsMu.Lock()
	old := doorbells
	doorbells = map[string]*doorbell{"x": d}
	doorbellsMu.Unlock()
	defer func() {
		doorbellsMu.Lock()
		doorbells = old
		doorbellsMu.Unlock()
	}()
	return eventsStatus(now)["x"]
}

func TestRunMalformedStreamURLNotLogged(t *testing.T) {
	streams.HandleFunc("homekit", func(string) (core.Producer, error) { return nil, nil })
	name := "lifecycle-" + t.Name()
	_, err := streams.New(name, "homekit://host:xx/?client_private=SECRET")
	require.NoError(t, err)
	t.Cleanup(func() { streams.Delete(name) })

	err = newDoorbell("door", name, "").run()
	require.Error(t, err)
	require.NotContains(t, err.Error(), "SECRET")
}

func TestRunReportsDisconnectReason(t *testing.T) {
	f := newFakeAcc(t, func(int) accOpts {
		return accOpts{pings: -1, closeAfterSub: 50 * time.Millisecond}
	})
	d := newTestDoorbell(t, f, "")
	err := waitRun(t, runAsync(d), runTimeout)
	require.ErrorContains(t, err, "connection closed")
	require.ErrorIs(t, err, io.EOF)
}

func TestRunLostSubscription(t *testing.T) {
	var active atomic.Bool
	active.Store(true)
	f := newFakeAcc(t, func(int) accOpts { return accOpts{pings: -1, eventState: active.Load} })
	d := newTestDoorbell(t, f, "")
	getLastOK := func() time.Time {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.lastOK
	}
	connected := func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return !d.subscribedAt.IsZero()
	}

	ch := runAsync(d)
	require.Eventually(t, connected, runTimeout, time.Millisecond)
	first := getLastOK()
	require.Eventually(t, func() bool { return getLastOK().After(first) }, runTimeout, time.Millisecond)

	active.Store(false)
	require.ErrorIs(t, waitRun(t, ch, runTimeout), errSubscriptionLost)
	lost := getLastOK()

	// The accessory accepts the new subscription but still reports it as
	// inactive. The connection stays, but last_ok must get old.
	ch = runAsync(d)
	require.Eventually(t, func() bool { return f.conns.Load() == 2 && connected() }, runTimeout, time.Millisecond)
	select {
	case err := <-ch:
		t.Fatalf("reconnect loop: %v", err)
	case <-time.After(10 * d.pingInterval):
	}
	require.Equal(t, lost, getLastOK())

	active.Store(true)
	require.Eventually(t, func() bool { return getLastOK().After(lost) }, runTimeout, time.Millisecond)
}
