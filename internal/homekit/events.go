package homekit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	neturl "net/url"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/hap"
)

// HAP service/characteristic types for doorbell
const (
	TypeDoorbellService             = "121" // Doorbell service
	TypeProgrammableSwitchEvent     = "73"  // Programmable Switch Event characteristic
	TypeStatelessProgrammableSwitch = "89"  // Stateless Programmable Switch service (fallback)
)

// Programmable Switch Event values
const (
	SwitchEventSinglePress = 0
	SwitchEventDoublePress = 1
	SwitchEventLongPress   = 2
)

const (
	maxWebhookResponseBody = 1 << 20 // 1 MiB
	reconnectSlow          = 10 * time.Second
	reconnectFast          = time.Second
	minLived               = 60 * time.Second // shorter subscribed connections are not worth a fast retry
	setupTimeout           = 10 * time.Second
	pingInterval           = 30 * time.Second
	pingTimeout            = 10 * time.Second

	// right after subscribing the accessory may report the current value
	// (null) which is not a press
	initialStateWindow = 2 * time.Second
)

var webhookDelays = []time.Duration{
	1 * time.Second, 2 * time.Second, 4 * time.Second,
	8 * time.Second, 15 * time.Second, 30 * time.Second,
}

// DoorbellEvent is sent to webhook and SSE listeners when the doorbell is pressed.
type DoorbellEvent struct {
	Stream    string `json:"stream"` // configured stream name
	Name      string `json:"name"`   // event name from the events config
	Event     string `json:"event"`
	Value     int    `json:"value"`
	Timestamp string `json:"timestamp"`
}

type eventConfig struct {
	Stream  string `yaml:"stream"`
	Webhook string `yaml:"webhook"`
}

var (
	webhookHTTPClient = &http.Client{
		Timeout: 10 * time.Second,
		// Redirects can silently move a webhook to another host.
		// Keep the configured destination explicit.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	sseListenersMu sync.Mutex
	sseListeners   []chan DoorbellEvent

	doorbellsMu sync.Mutex
	doorbells   = map[string]*doorbell{}
)

func addSSEListener(ch chan DoorbellEvent) {
	sseListenersMu.Lock()
	sseListeners = append(sseListeners, ch)
	sseListenersMu.Unlock()
}

func removeSSEListener(ch chan DoorbellEvent) {
	sseListenersMu.Lock()
	for i, l := range sseListeners {
		if l == ch {
			sseListeners = append(sseListeners[:i], sseListeners[i+1:]...)
			break
		}
	}
	sseListenersMu.Unlock()
}

func notifySSEListeners(ev DoorbellEvent) {
	sseListenersMu.Lock()
	for _, ch := range sseListeners {
		select {
		case ch <- ev:
		default: // don't block if listener is slow
		}
	}
	sseListenersMu.Unlock()
}

// doorbell is one configured event listener and its status.
type doorbell struct {
	name    string
	stream  string
	webhook string
	delays  []time.Duration

	// overridable in tests
	setupTimeout  time.Duration
	pingInterval  time.Duration
	pingTimeout   time.Duration
	initialWindow time.Duration

	mu           sync.Mutex
	started      time.Time
	connected    bool
	lastOK       time.Time
	lastPress    time.Time
	subscribedAt time.Time

	// only used by the listener goroutine
	eventStateAnswered    bool // the accessory answered the event state query once
	skipEventState        bool // use only the plain ping
	subscriptionConfirmed bool // on the current connection
	subscriptionLost      bool // until the accessory confirms a new one, blocks lastOK
}

func newDoorbell(name, stream, webhook string) *doorbell {
	return &doorbell{
		name:    name,
		stream:  stream,
		webhook: webhook,
		delays:  webhookDelays,

		setupTimeout:  setupTimeout,
		pingInterval:  pingInterval,
		pingTimeout:   pingTimeout,
		initialWindow: initialStateWindow,
		started:       time.Now(),
	}
}

func initEvents() {
	var cfg struct {
		Mod map[string]eventConfig `yaml:"events"`
	}
	app.LoadConfig(&cfg)

	if cfg.Mod == nil {
		return
	}

	for name, conf := range cfg.Mod {
		streamName := conf.Stream
		if streamName == "" {
			streamName = name
		}

		webhook := conf.Webhook
		if webhook != "" {
			u, err := validateWebhookURL(webhook)
			if err != nil {
				log.Error().Err(sanitizeErr(err)).Msgf("[events] %s: invalid webhook URL, webhook disabled", name)
				webhook = ""
			} else {
				log.Info().Msgf("[events] %s: webhook %s", name, safeURL(u))
			}
		}

		d := newDoorbell(name, streamName, webhook)

		doorbellsMu.Lock()
		doorbells[name] = d
		doorbellsMu.Unlock()

		go d.loop()
	}
}

func (d *doorbell) loop() {
	for {
		err := d.run()
		d.setConnected(false)

		d.mu.Lock()
		subscribedAt := d.subscribedAt
		d.mu.Unlock()

		delay := reconnectDelay(subscribedAt, time.Now())
		log.Error().Err(err).Msgf("[events] %s listener failed, reconnecting in %s", d.name, delay)
		time.Sleep(delay)
	}
}

// reconnectDelay is short only after a connection that was subscribed for a
// while, to close the blind window after a drop without a tight loop on an
// accessory that accepts the subscription and drops right away.
func reconnectDelay(subscribedAt, now time.Time) time.Duration {
	if !subscribedAt.IsZero() && now.Sub(subscribedAt) >= minLived {
		return reconnectFast
	}
	return reconnectSlow
}

func (d *doorbell) setConnected(v bool) {
	d.mu.Lock()
	d.connected = v
	d.mu.Unlock()
}

func (d *doorbell) markOK(now time.Time) {
	d.mu.Lock()
	d.lastOK = now
	d.mu.Unlock()
}

func (d *doorbell) run() error {
	// first, so that every early return tells loop() this connection never subscribed
	d.mu.Lock()
	d.subscribedAt = time.Time{}
	d.mu.Unlock()
	d.subscriptionConfirmed = false

	stream := streams.Get(d.stream)
	if stream == nil {
		return fmt.Errorf("stream %q not found", d.stream)
	}

	rawURL := findHomeKitURL(stream.Sources())
	if rawURL == "" {
		return fmt.Errorf("stream %q has no homekit source", d.stream)
	}

	// the URL holds the client private key and the parse error quotes it
	if _, err := neturl.Parse(rawURL); err != nil {
		return errors.New("malformed homekit URL")
	}

	log.Info().Msgf("[events] %s: connecting to %s", d.name, d.stream)

	client, err := hap.Dial(rawURL)
	if err != nil {
		return fmt.Errorf("dial: %w", sanitizeErr(err))
	}
	defer client.Close()

	// a silent accessory must not hang the listener before the first ping
	if err = client.Conn.SetReadDeadline(time.Now().Add(d.setupTimeout)); err != nil {
		return err
	}

	acc, err := client.GetFirstAccessory()
	if err != nil {
		return fmt.Errorf("get accessories: %w", err)
	}

	iid := findSwitchEventIID(acc)
	if iid == 0 {
		return fmt.Errorf("no Programmable Switch Event characteristic found on %q", d.stream)
	}

	log.Info().Msgf("[events] %s: found switch event characteristic IID=%d", d.name, iid)

	// OnEvent runs on the reader goroutine and must not block
	client.OnEvent = func(res *http.Response) {
		body, err := io.ReadAll(res.Body)
		if err != nil {
			log.Error().Err(err).Msgf("[events] %s: read event body", d.name)
			return
		}
		d.handleEvent(iid, body, time.Now())
	}

	// demuxes events from regular responses on the encrypted connection
	client.StartEventsReader()

	if err = client.SubscribeEvent(iid); err != nil {
		return fmt.Errorf("subscribe event: %w", err)
	}

	if err = client.Conn.SetReadDeadline(time.Time{}); err != nil {
		return err
	}

	now := time.Now()
	d.mu.Lock()
	d.subscribedAt = now
	d.connected = true
	if !d.subscriptionLost {
		d.lastOK = now
	}
	d.mu.Unlock()

	log.Info().Msgf("[events] %s: subscribed to doorbell events", d.name)

	// keepalive detects dead connections faster than TCP timeouts
	ticker := time.NewTicker(d.pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-client.Done():
			return fmt.Errorf("connection closed: %w", client.Err())
		case <-ticker.C:
		}

		if err = d.keepalive(client, iid); err != nil {
			return fmt.Errorf("keepalive failed: %w", err)
		}
		if !d.subscriptionLost {
			d.markOK(time.Now())
		}
	}
}

var errSubscriptionLost = errors.New("accessory lost the event subscription")

type eventClient interface {
	EventState(iid uint64, timeout time.Duration) (active, known bool, err error)
	Ping(id string, timeout time.Duration) error
}

// keepalive checks the connection and, if the accessory reports it, that the
// subscription is still active. Otherwise a listener could answer every ping
// and never get a press.
func (d *doorbell) keepalive(client eventClient, iid uint64) error {
	if !d.skipEventState {
		active, known, err := client.EventState(iid, d.pingTimeout)
		if err != nil {
			// the accessory may ignore this query instead of rejecting it
			if !d.eventStateAnswered {
				d.skipEventState = true
			}
			return err
		}
		d.eventStateAnswered = true

		switch {
		case active:
			if !d.subscriptionConfirmed {
				log.Info().Msgf("[events] %s: accessory confirms the subscription", d.name)
			}
			d.subscriptionConfirmed = true
			d.subscriptionLost = false
			return nil
		case known && d.subscriptionConfirmed:
			d.subscriptionLost = true
			return errSubscriptionLost
		case known:
			// Never confirmed on this connection, so another reconnect won't
			// help. Stay connected, events may arrive anyway.
			return nil
		}
	}

	return client.Ping(fmt.Sprintf("%d.%d", hap.DeviceAID, iid), d.pingTimeout)
}

// parsePress maps the raw characteristic value to an event. A null value
// right after subscribing is the initial state, later it is taken as a press
// because it is unknown what the device sends on a real press.
func parsePress(value any, sinceSubscribe, window time.Duration) (event string, code int, ok bool) {
	switch v := value.(type) {
	case nil:
		if sinceSubscribe < window {
			return "", 0, false
		}
		return "single_press", SwitchEventSinglePress, true
	case float64:
		code = int(v)
		if float64(code) != v {
			return "", 0, false
		}
	case int:
		code = v
	default:
		return "", 0, false
	}

	switch code {
	case SwitchEventSinglePress:
		return "single_press", code, true
	case SwitchEventDoublePress:
		return "double_press", code, true
	case SwitchEventLongPress:
		return "long_press", code, true
	}
	return "", 0, false
}

func (d *doorbell) handleEvent(iid uint64, body []byte, now time.Time) {
	var chars hap.JSONCharacters
	if err := json.Unmarshal(body, &chars); err != nil {
		log.Error().Err(err).Msgf("[events] %s: unmarshal event", d.name)
		return
	}

	for _, char := range chars.Value {
		if char.IID != iid {
			continue
		}

		d.mu.Lock()
		var since time.Duration
		if !d.subscribedAt.IsZero() {
			since = now.Sub(d.subscribedAt)
		}
		d.mu.Unlock()

		eventName, code, ok := parsePress(char.Value, since, d.initialWindow)
		log.Info().Msgf("[events] %s: raw value %#v, press=%t", d.name, char.Value, ok)
		if !ok {
			continue
		}

		log.Info().Msgf("[events] %s: doorbell %s", d.name, eventName)

		d.mu.Lock()
		d.lastPress = now
		d.mu.Unlock()

		ev := DoorbellEvent{
			Stream:    d.stream,
			Name:      d.name,
			Event:     eventName,
			Value:     code,
			Timestamp: now.UTC().Format(time.RFC3339),
		}

		notifySSEListeners(ev)

		if d.webhook != "" {
			go func() {
				if err := postWebhook(d.webhook, ev, d.delays); err != nil {
					log.Error().Err(err).Msgf("[events] %s: webhook failed", d.name)
				}
			}()
		}
	}
}

// findSwitchEventIID searches the accessory for a Programmable Switch Event
// characteristic. It first looks in the Doorbell service (type "121"), then
// falls back to Stateless Programmable Switch (type "89").
func findSwitchEventIID(acc *hap.Accessory) uint64 {
	// Try Doorbell service first
	for _, svc := range acc.Services {
		if svc.Type == TypeDoorbellService {
			for _, char := range svc.Characters {
				if char.Type == TypeProgrammableSwitchEvent {
					return char.IID
				}
			}
		}
	}

	// Fallback: Stateless Programmable Switch service
	for _, svc := range acc.Services {
		if svc.Type == TypeStatelessProgrammableSwitch {
			for _, char := range svc.Characters {
				if char.Type == TypeProgrammableSwitchEvent {
					return char.IID
				}
			}
		}
	}

	// Last resort: any service with the characteristic
	for _, svc := range acc.Services {
		for _, char := range svc.Characters {
			if char.Type == TypeProgrammableSwitchEvent {
				return char.IID
			}
		}
	}

	return 0
}

// postWebhook sends the event, retrying on network errors, 429 and 5xx after
// each of the delays. The returned error and all logs never contain the URL
// path, query or credentials.
func postWebhook(rawURL string, ev DoorbellEvent, delays []time.Duration) error {
	u, err := validateWebhookURL(rawURL)
	if err != nil {
		return sanitizeErr(err)
	}
	host := safeURL(u)

	body, err := json.Marshal(ev)
	if err != nil {
		return err
	}

	for attempt := 0; ; attempt++ {
		retry, err := postWebhookOnce(u, body)
		if err == nil {
			return nil
		}
		if !retry || attempt >= len(delays) {
			return fmt.Errorf("webhook %s: %w", host, err)
		}

		log.Warn().Msgf("[events] webhook %s: %v, retry in %s", host, err, delays[attempt])
		time.Sleep(delays[attempt])
	}
}

func postWebhookOnce(u *neturl.URL, body []byte) (retry bool, err error) {
	req, err := http.NewRequest(http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return false, sanitizeErr(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := webhookHTTPClient.Do(req)
	if err != nil {
		return true, sanitizeErr(err)
	}
	defer resp.Body.Close()

	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxWebhookResponseBody))

	switch {
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return true, fmt.Errorf("status %d", resp.StatusCode)
	case resp.StatusCode >= 300:
		return false, fmt.Errorf("status %d", resp.StatusCode)
	}
	return false, nil
}

// sanitizeErr drops the full URL, that net/http puts in its errors
func sanitizeErr(err error) error {
	var ue *neturl.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// safeURL returns only scheme and host
func safeURL(u *neturl.URL) string {
	return u.Scheme + "://" + u.Host
}

func validateWebhookURL(rawURL string) (*neturl.URL, error) {
	webhookURL, err := neturl.Parse(rawURL)
	if err != nil {
		// the parse error quotes the input
		return nil, errors.New("malformed webhook URL")
	}
	if webhookURL.Scheme != "http" && webhookURL.Scheme != "https" {
		return nil, errors.New("unsupported webhook scheme")
	}
	if webhookURL.Host == "" {
		return nil, fmt.Errorf("webhook URL missing host")
	}
	return webhookURL, nil
}

type doorbellStatus struct {
	Stream     string `json:"stream"`
	Connected  bool   `json:"connected"`
	LastOK     string `json:"last_ok"`
	LastOKAgeS int64  `json:"last_ok_age_s"`
	LastPress  string `json:"last_press"`
}

// eventsStatus reports every configured listener. The age counts from the
// listener start until the first success, so it keeps growing while
// disconnected.
func eventsStatus(now time.Time) map[string]doorbellStatus {
	doorbellsMu.Lock()
	defer doorbellsMu.Unlock()

	res := make(map[string]doorbellStatus, len(doorbells))
	for name, d := range doorbells {
		d.mu.Lock()
		st := doorbellStatus{Stream: d.stream, Connected: d.connected}
		ref := d.started
		if !d.lastOK.IsZero() {
			ref = d.lastOK
			st.LastOK = d.lastOK.UTC().Format(time.RFC3339)
		}
		if !d.lastPress.IsZero() {
			st.LastPress = d.lastPress.UTC().Format(time.RFC3339)
		}
		d.mu.Unlock()

		if age := now.Sub(ref); age > 0 {
			st.LastOKAgeS = int64(age / time.Second)
		}
		res[name] = st
	}
	return res
}
