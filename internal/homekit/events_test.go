package homekit

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestFindSwitchEventIID_DoorbellService(t *testing.T) {
	acc := &hap.Accessory{
		AID: 1,
		Services: []*hap.Service{
			{Type: "3E"}, // AccessoryInformation
			{
				Type: TypeDoorbellService, // "121"
				Characters: []*hap.Character{
					{Type: "73", IID: 900},
				},
			},
		},
	}

	iid := findSwitchEventIID(acc)
	if iid != 900 {
		t.Fatalf("expected IID 900, got %d", iid)
	}
}

func TestFindSwitchEventIID_StatelessSwitch(t *testing.T) {
	acc := &hap.Accessory{
		AID: 1,
		Services: []*hap.Service{
			{Type: "3E"},
			{
				Type: TypeStatelessProgrammableSwitch, // "89"
				Characters: []*hap.Character{
					{Type: "73", IID: 500},
				},
			},
		},
	}

	iid := findSwitchEventIID(acc)
	if iid != 500 {
		t.Fatalf("expected IID 500, got %d", iid)
	}
}

func TestFindSwitchEventIID_DoorbellPreferred(t *testing.T) {
	// If both Doorbell and StatelessProgrammableSwitch exist,
	// the Doorbell service should be preferred.
	acc := &hap.Accessory{
		AID: 1,
		Services: []*hap.Service{
			{
				Type: TypeStatelessProgrammableSwitch,
				Characters: []*hap.Character{
					{Type: "73", IID: 500},
				},
			},
			{
				Type: TypeDoorbellService,
				Characters: []*hap.Character{
					{Type: "73", IID: 900},
				},
			},
		},
	}

	iid := findSwitchEventIID(acc)
	if iid != 900 {
		t.Fatalf("expected IID 900 (doorbell preferred), got %d", iid)
	}
}

func TestFindSwitchEventIID_FallbackAnyService(t *testing.T) {
	acc := &hap.Accessory{
		AID: 1,
		Services: []*hap.Service{
			{
				Type: "FF", // unknown service
				Characters: []*hap.Character{
					{Type: "73", IID: 123},
				},
			},
		},
	}

	iid := findSwitchEventIID(acc)
	if iid != 123 {
		t.Fatalf("expected IID 123 (fallback), got %d", iid)
	}
}

func TestFindSwitchEventIID_NotFound(t *testing.T) {
	acc := &hap.Accessory{
		AID: 1,
		Services: []*hap.Service{
			{
				Type: "110", // CameraRTPStreamManagement
				Characters: []*hap.Character{
					{Type: "114", IID: 10},
				},
			},
		},
	}

	iid := findSwitchEventIID(acc)
	if iid != 0 {
		t.Fatalf("expected IID 0 (not found), got %d", iid)
	}
}

func TestSSEListeners(t *testing.T) {
	ch := make(chan DoorbellEvent, 8)
	addSSEListener(ch)

	ev := DoorbellEvent{
		Stream: "test",
		Event:  "single_press",
		Value:  0,
	}
	notifySSEListeners(ev)

	select {
	case got := <-ch:
		if got.Stream != "test" || got.Event != "single_press" {
			t.Fatalf("unexpected event: %+v", got)
		}
	default:
		t.Fatal("expected event on channel")
	}

	removeSSEListener(ch)
	notifySSEListeners(ev)

	select {
	case <-ch:
		t.Fatal("should not receive event after removal")
	default:
		// expected
	}
}

func captureLog(t *testing.T) *bytes.Buffer {
	var buf bytes.Buffer
	old := log
	log = zerolog.New(&buf)
	t.Cleanup(func() { log = old })
	return &buf
}

var fastDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}

func TestWebhookRetry(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		n := len(bodies)
		mu.Unlock()
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	ev := DoorbellEvent{Stream: "cam", Name: "door", Event: "single_press", Timestamp: "2026-01-02T03:04:05Z"}
	require.NoError(t, postWebhook(srv.URL+"/hook", ev, fastDelays))

	require.Len(t, bodies, 3)
	require.Equal(t, bodies[0], bodies[1])
	require.Equal(t, bodies[0], bodies[2])
	require.Contains(t, bodies[2], `"timestamp":"2026-01-02T03:04:05Z"`)
}

func TestWebhookRetryExhausted(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	err := postWebhook(srv.URL, DoorbellEvent{}, fastDelays)
	require.Error(t, err)
	require.EqualValues(t, len(fastDelays)+1, calls.Load())
}

func TestWebhookNoRetryOn4xx(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusFound} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if status == http.StatusFound {
				http.Redirect(w, r, "http://example.com/", status)
				return
			}
			w.WriteHeader(status)
		}))

		err := postWebhook(srv.URL, DoorbellEvent{}, fastDelays)
		srv.Close()
		require.Error(t, err, status)
		require.EqualValues(t, 1, calls.Load(), status)
	}
}

func TestWebhookLogMasksURL(t *testing.T) {
	buf := captureLog(t)

	// network error: net/http puts the full URL into its error
	srv := httptest.NewServer(http.NotFoundHandler())
	addr := srv.Listener.Addr().String()
	srv.Close()

	secret := "http://user:pass@" + addr + "/api/webhook/secret-id?token=abc"
	err := postWebhook(secret, DoorbellEvent{}, fastDelays[:1])
	require.Error(t, err)

	out := buf.String() + err.Error()
	require.Contains(t, out, "http://"+addr)
	for _, s := range []string{"secret-id", "token", "user", "pass", "/api/webhook"} {
		require.NotContains(t, out, s)
	}

	// status error path
	srv = httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	err = postWebhook(srv.URL+"/api/webhook/secret-id", DoorbellEvent{}, nil)
	require.Error(t, err)
	require.NotContains(t, err.Error()+buf.String(), "secret-id")
}

func TestWebhookInvalidURL(t *testing.T) {
	err := postWebhook("ftp://example.com/x", DoorbellEvent{}, nil)
	require.Error(t, err)
	err = postWebhook("http:///x", DoorbellEvent{}, nil)
	require.Error(t, err)
}

func TestParsePress(t *testing.T) {
	for value, want := range map[float64]string{0: "single_press", 1: "double_press", 2: "long_press"} {
		ev, code, ok := parsePress(value, time.Hour, initialStateWindow)
		require.True(t, ok)
		require.Equal(t, want, ev)
		require.EqualValues(t, value, code)
	}

	_, _, ok := parsePress(float64(7), time.Hour, initialStateWindow)
	require.False(t, ok)
	_, _, ok = parsePress("x", time.Hour, initialStateWindow)
	require.False(t, ok)

	_, _, ok = parsePress(nil, time.Second, initialStateWindow)
	require.False(t, ok)

	_, _, ok = parsePress(nil, initialStateWindow-time.Nanosecond, initialStateWindow)
	require.False(t, ok)
	_, _, ok = parsePress(nil, initialStateWindow, initialStateWindow)
	require.True(t, ok)

	ev, code, ok := parsePress(nil, 3*time.Second, initialStateWindow)
	require.True(t, ok)
	require.Equal(t, "single_press", ev)
	require.Zero(t, code)
}

func TestEventStreamName(t *testing.T) {
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.Store(string(b))
	}))
	defer srv.Close()

	ch := make(chan DoorbellEvent, 1)
	addSSEListener(ch)
	defer removeSSEListener(ch)

	d := newDoorbell("door", "cam", srv.URL)
	d.delays = fastDelays
	d.handleEvent(9, []byte(`{"characteristics":[{"aid":1,"iid":9,"value":1},{"aid":1,"iid":8,"value":0}]}`), time.Now())

	ev := <-ch
	require.Equal(t, "cam", ev.Stream)
	require.Equal(t, "door", ev.Name)
	require.Equal(t, "double_press", ev.Event)
	require.Equal(t, 1, ev.Value)

	require.Eventually(t, func() bool { return got.Load() != nil }, 2*time.Second, time.Millisecond)
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(got.Load().(string)), &payload))
	require.Equal(t, "cam", payload["stream"])
	require.Equal(t, "door", payload["name"])
	require.Equal(t, "double_press", payload["event"])

	d.mu.Lock()
	require.False(t, d.lastPress.IsZero())
	d.mu.Unlock()
}

func TestWebhookDoesNotBlockOtherPresses(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			<-release
		}
	}))
	defer srv.Close()
	defer close(release)

	d := newDoorbell("door", "cam", srv.URL)
	d.delays = fastDelays
	body := []byte(`{"characteristics":[{"aid":1,"iid":9,"value":0}]}`)

	done := make(chan struct{})
	go func() {
		d.handleEvent(9, body, time.Now())
		d.handleEvent(9, body, time.Now())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleEvent blocked")
	}
	require.Eventually(t, func() bool { return calls.Load() == 2 }, 2*time.Second, time.Millisecond)
}

func TestEventsStatus(t *testing.T) {
	doorbellsMu.Lock()
	old := doorbells
	doorbells = map[string]*doorbell{}
	doorbellsMu.Unlock()
	t.Cleanup(func() {
		doorbellsMu.Lock()
		doorbells = old
		doorbellsMu.Unlock()
	})

	// no events configured
	rec := httptest.NewRecorder()
	apiHomekitEventsStatus(rec, httptest.NewRequest("GET", "/api/homekit/events/status", nil))
	require.JSONEq(t, `{}`, rec.Body.String())

	start := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	d := newDoorbell("door", "cam", "")
	d.started = start
	doorbellsMu.Lock()
	doorbells["door"] = d
	doorbellsMu.Unlock()

	// before first success: counts from start, last_ok empty
	st := eventsStatus(start.Add(100 * time.Second))["door"]
	require.Equal(t, doorbellStatus{Stream: "cam", LastOKAgeS: 100}, st)

	d.setConnected(true)
	d.markOK(start.Add(200 * time.Second))
	now := start.Add(212 * time.Second)
	st = eventsStatus(now)["door"]
	require.True(t, st.Connected)
	require.Equal(t, "2026-01-02T03:03:20Z", st.LastOK)
	require.EqualValues(t, 12, st.LastOKAgeS)
	require.Empty(t, st.LastPress)

	// grows without ping, also when disconnected
	d.setConnected(false)
	st = eventsStatus(now.Add(1000 * time.Second))["door"]
	require.False(t, st.Connected)
	require.EqualValues(t, 1012, st.LastOKAgeS)

	// JSON shape
	b, err := json.Marshal(eventsStatus(now))
	require.NoError(t, err)
	require.JSONEq(t, `{"door":{"stream":"cam","connected":false,"last_ok":"2026-01-02T03:03:20Z","last_ok_age_s":12,"last_press":""}}`, string(b))
}

func TestWebhookDefaultDelays(t *testing.T) {
	require.Equal(t, []time.Duration{
		1 * time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 15 * time.Second, 30 * time.Second,
	}, webhookDelays)
	require.Equal(t, webhookDelays, newDoorbell("a", "b", "").delays)
}

func TestWebhookMalformedURLNotLeaked(t *testing.T) {
	buf := captureLog(t)
	for _, raw := range []string{"http://user:pa/ss@host/", "http://exa mple.com/secret-id", "://secret-id"} {
		_, err := validateWebhookURL(raw)
		require.EqualError(t, err, "malformed webhook URL", raw)
		err = postWebhook(raw, DoorbellEvent{}, nil)
		require.NotContains(t, err.Error(), "secret-id")
		require.NotContains(t, err.Error(), "pa/ss")
	}
	require.Empty(t, buf.String())
}

func TestEventsStatusLastPress(t *testing.T) {
	d := newDoorbell("door", "cam", "")
	d.handleEvent(9, []byte(`{"characteristics":[{"aid":1,"iid":9,"value":2}]}`), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	require.Equal(t, "2026-01-02T03:04:05Z", eventsStatusFor(d).LastPress)
}

func TestReconnectDelay(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	// never subscribed (dial or setup failed)
	require.Equal(t, 10*time.Second, reconnectDelay(time.Time{}, now))
	// subscribed but dropped right away, no tight loop
	require.Equal(t, 10*time.Second, reconnectDelay(now.Add(-59*time.Second), now))
	// lived long enough
	require.Equal(t, time.Second, reconnectDelay(now.Add(-60*time.Second), now))
	require.Equal(t, time.Second, reconnectDelay(now.Add(-time.Hour), now))
}

func TestDefaultInitialWindow(t *testing.T) {
	require.Equal(t, 2*time.Second, newDoorbell("a", "b", "").initialWindow)
}

func TestUnsupportedSchemeNotQuoted(t *testing.T) {
	_, err := validateWebhookURL("secretuser:pw@example.com/x")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secretuser")
}

func TestRunResetsSubscribedAtOnEarlyError(t *testing.T) {
	d := newDoorbell("door", "no-such-stream-for-reset-test", "")
	old := time.Now().Add(-time.Hour)
	d.subscribedAt = old

	require.Error(t, d.run())

	d.mu.Lock()
	got := d.subscribedAt
	d.mu.Unlock()
	require.True(t, got.IsZero())
	require.Equal(t, reconnectSlow, reconnectDelay(got, time.Now()))
}

type fakeEventClient struct {
	active, known bool
	stateErr      error
	pingErr       error
	pings         int
}

func (f *fakeEventClient) EventState(uint64, time.Duration) (active, known bool, err error) {
	return f.active, f.known, f.stateErr
}

func (f *fakeEventClient) Ping(string, time.Duration) error {
	f.pings++
	return f.pingErr
}

func TestKeepaliveNeverConfirmed(t *testing.T) {
	// an accessory that always reports false must not cause a reconnect loop
	d := newDoorbell("door", "door", "")
	c := &fakeEventClient{active: false, known: true}
	require.NoError(t, d.keepalive(c, 5))
	require.NoError(t, d.keepalive(c, 5))
	require.False(t, d.subscriptionLost)
}

func TestKeepaliveUnknownFallsBackToPing(t *testing.T) {
	d := newDoorbell("door", "door", "")
	c := &fakeEventClient{}
	require.NoError(t, d.keepalive(c, 5))
	require.Equal(t, 1, c.pings)

	c.pingErr = errors.New("ping")
	require.ErrorIs(t, d.keepalive(c, 5), c.pingErr)
}

func TestKeepaliveDeadConnection(t *testing.T) {
	d := newDoorbell("door", "door", "")
	c := &fakeEventClient{stateErr: errors.New("timeout")}
	require.ErrorIs(t, d.keepalive(c, 5), c.stateErr)
	require.Zero(t, c.pings)

	// never answered, so the next connection uses the plain ping
	require.NoError(t, d.keepalive(c, 5))
	require.Equal(t, 1, c.pings)
}

func TestKeepaliveDeadConnectionAfterAnswer(t *testing.T) {
	d := newDoorbell("door", "door", "")
	c := &fakeEventClient{active: true, known: true}
	require.NoError(t, d.keepalive(c, 5))

	c.stateErr = errors.New("timeout")
	require.Error(t, d.keepalive(c, 5))
	require.Error(t, d.keepalive(c, 5))
	require.Zero(t, c.pings, "the query is supported, a dead connection must not disable it")
}
