package hap

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/hap/chacha20poly1305"
	"github.com/AlexxIT/go2rtc/pkg/hap/curve25519"
	"github.com/AlexxIT/go2rtc/pkg/hap/ed25519"
	"github.com/AlexxIT/go2rtc/pkg/hap/hkdf"
	"github.com/AlexxIT/go2rtc/pkg/hap/tlv8"
	"github.com/AlexxIT/go2rtc/pkg/mdns"
)

const (
	ConnDialTimeout = time.Second * 3
	ConnDeadline    = time.Second * 3

	HandshakeTimeout = 10 * time.Second
)

// Client for HomeKit. DevicePublic can be null.
type Client struct {
	DeviceAddress string // including port
	DeviceID      string // aka. Accessory
	DevicePublic  []byte
	ClientID      string // aka. Controller
	ClientPrivate []byte

	OnEvent func(res *http.Response)
	//Output  func(msg any)

	Conn   net.Conn
	reader *bufio.Reader

	res  chan *http.Response
	done chan struct{}
	err  error
}

func Dial(rawURL string) (*Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		// the parse error quotes the URL, which holds the client private key
		return nil, errors.New("hap: malformed URL")
	}

	query := u.Query()
	c := &Client{
		DeviceAddress: u.Host,
		DeviceID:      query.Get("device_id"),
		DevicePublic:  DecodeKey(query.Get("device_public")),
		ClientID:      query.Get("client_id"),
		ClientPrivate: DecodeKey(query.Get("client_private")),
	}

	if err = c.Dial(); err != nil {
		return nil, err
	}

	return c, nil
}

func (c *Client) ClientPublic() []byte {
	return c.ClientPrivate[32:]
}

func (c *Client) URL() string {
	return fmt.Sprintf(
		"homekit://%s?device_id=%s&device_public=%16x&client_id=%s&client_private=%32x",
		c.DeviceAddress, c.DeviceID, c.DevicePublic, c.ClientID, c.ClientPrivate,
	)
}

func (c *Client) DeviceHost() string {
	if i := strings.IndexByte(c.DeviceAddress, ':'); i > 0 {
		return c.DeviceAddress[:i]
	}
	return c.DeviceAddress
}

func (c *Client) Dial() (err error) {
	if len(c.ClientID) == 0 || len(c.ClientPrivate) == 0 {
		return errors.New("hap: can't dial witout client_id or client_private")
	}

	// update device address (host and/or port) before dial
	_ = mdns.QueryOrDiscovery(c.DeviceHost(), mdns.ServiceHAP, func(entry *mdns.ServiceEntry) bool {
		if entry.Complete() && entry.Info["id"] == c.DeviceID {
			c.DeviceAddress = entry.Addr()
			return true
		}
		return false
	})

	conn, err := net.DialTimeout("tcp", c.DeviceAddress, ConnDialTimeout)
	if err != nil {
		return
	}

	defer func() {
		if err != nil {
			_ = conn.Close()
		}
	}()

	if err = conn.SetDeadline(time.Now().Add(HandshakeTimeout)); err != nil {
		return
	}

	c.Conn = conn
	c.reader = bufio.NewReader(c.Conn)

	// STEP M1: send our session public to device
	sessionPublic, sessionPrivate := curve25519.GenerateKeyPair()

	// 1. Send sessionPublic
	plainM1 := struct {
		PublicKey string `tlv8:"3"`
		State     byte   `tlv8:"6"`
	}{
		PublicKey: string(sessionPublic),
		State:     StateM1,
	}
	res, err := c.Post(PathPairVerify, MimeTLV8, tlv8.MarshalReader(plainM1))
	if err != nil {
		return
	}

	// STEP M2: unpack deviceID from response
	var cipherM2 struct {
		PublicKey     string `tlv8:"3"`
		EncryptedData string `tlv8:"5"`
		State         byte   `tlv8:"6"`
	}
	if err = tlv8.UnmarshalReader(res.Body, res.ContentLength, &cipherM2); err != nil {
		return err
	}
	if cipherM2.State != StateM2 {
		return newResponseError(plainM1, cipherM2)
	}

	// 1. generate session shared key
	sessionShared, err := curve25519.SharedSecret(sessionPrivate, []byte(cipherM2.PublicKey))
	if err != nil {
		return
	}

	sessionKey, err := hkdf.Sha512(
		sessionShared, "Pair-Verify-Encrypt-Salt", "Pair-Verify-Encrypt-Info",
	)
	if err != nil {
		return
	}

	// 2. decrypt M2 response with session key
	b, err := chacha20poly1305.Decrypt(sessionKey, "PV-Msg02", []byte(cipherM2.EncryptedData))
	if err != nil {
		return
	}

	// 3. unpack payload from TLV8
	var plainM2 struct {
		Identifier string `tlv8:"1"`
		Signature  string `tlv8:"10"`
	}
	if err = tlv8.Unmarshal(b, &plainM2); err != nil {
		return
	}

	// 4. verify signature for M2 response with device public
	// device session + device id + our session
	if c.DevicePublic != nil {
		b = Append(cipherM2.PublicKey, plainM2.Identifier, sessionPublic)
		if !ed25519.ValidateSignature(c.DevicePublic, b, []byte(plainM2.Signature)) {
			return errors.New("hap: ValidateSignature")
		}
	}

	// STEP M3: send our clientID to device
	// 1. generate signature with our private key
	// (our session + our ID + device session)
	b = Append(sessionPublic, c.ClientID, cipherM2.PublicKey)
	if b, err = ed25519.Signature(c.ClientPrivate, b); err != nil {
		return
	}

	// 2. generate payload
	plainM3 := struct {
		Identifier string `tlv8:"1"`
		Signature  string `tlv8:"10"`
	}{
		Identifier: c.ClientID,
		Signature:  string(b),
	}
	if b, err = tlv8.Marshal(plainM3); err != nil {
		return
	}

	// 4. encrypt payload with session key
	if b, err = chacha20poly1305.Encrypt(sessionKey, "PV-Msg03", b); err != nil {
		return
	}

	// 4. generate request
	cipherM3 := struct {
		EncryptedData string `tlv8:"5"`
		State         byte   `tlv8:"6"`
	}{
		State:         StateM3,
		EncryptedData: string(b),
	}
	if res, err = c.Post(PathPairVerify, MimeTLV8, tlv8.MarshalReader(cipherM3)); err != nil {
		return
	}

	// STEP M4. Read response
	var plainM4 struct {
		State byte `tlv8:"6"`
	}
	if err = tlv8.UnmarshalReader(res.Body, res.ContentLength, &plainM4); err != nil {
		return
	}
	if plainM4.State != StateM4 {
		return newResponseError(cipherM3, plainM4)
	}

	rw := bufio.NewReadWriter(c.reader, bufio.NewWriter(conn))

	// like tls.Client wrapper over net.Conn
	hapConn, err := NewConn(conn, rw, sessionShared, true)
	if err != nil {
		return
	}

	if err = conn.SetDeadline(time.Time{}); err != nil {
		return
	}

	c.Conn = hapConn
	// new reader for new conn
	c.reader = bufio.NewReader(c.Conn)

	return
}

func (c *Client) Close() error {
	if c.Conn == nil {
		return nil
	}
	return c.Conn.Close()
}

// StartEventsReader starts the background goroutine that demuxes regular
// HTTP responses from EVENT/1.0 push notifications on the encrypted
// connection.  Must be called before SubscribeEvent and before any
// concurrent request/response exchange that could race with events.
// Repeated calls are no-op.
func (c *Client) StartEventsReader() {
	if c.res != nil {
		return
	}

	// must exist before the first request, otherwise Do reads from the conn
	// concurrently with eventsReader
	c.res = make(chan *http.Response, 1)
	c.done = make(chan struct{})

	go c.eventsReader()
}

// Err returns why the events reader ended. Only safe to call after Done is
// closed.
func (c *Client) Err() error {
	return c.err
}

// Done is closed when the events reader ends, so the connection is dead.
// Returns nil (blocks forever in select) before StartEventsReader.
func (c *Client) Done() <-chan struct{} {
	return c.done
}

// SubscribeEvent asks the accessory to push EVENT notifications for the
// characteristic identified by its IID.  The events will arrive on the
// OnEvent callback.  StartEventsReader must be called first.
func (c *Client) SubscribeEvent(iid uint64) error {
	v := JSONCharacters{
		Value: []JSONCharacter{
			{AID: DeviceAID, IID: iid, Event: true},
		},
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}

	res, err := c.Put(PathCharacteristics, MimeJSON, bytes.NewReader(body))
	if err != nil {
		return err
	}

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil // 204 No Content
	}

	v = JSONCharacters{}
	if err = json.Unmarshal(data, &v); err != nil {
		return err
	}
	for _, char := range v.Value {
		if char.Status != nil && char.Status != float64(0) {
			return fmt.Errorf("hap: subscribe to %d.%d failed with status: %v", char.AID, char.IID, char.Status)
		}
	}
	return nil
}

// Ping checks that the accessory still answers, by reading the characteristic
// id (format "aid.iid"). The connection is unusable after an error.
func (c *Client) Ping(id string, timeout time.Duration) error {
	if err := c.Conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if _, err := c.GetCharacters(id); err != nil {
		return err
	}
	return c.Conn.SetReadDeadline(time.Time{})
}

// EventState reads whether the accessory still sends events for the
// characteristic over this connection. An answer without this info (it is
// optional) returns known=false and doesn't prove that the accessory is fine.
// The connection is unusable after an error.
func (c *Client) EventState(iid uint64, timeout time.Duration) (active, known bool, err error) {
	if err = c.Conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return false, false, err
	}

	res, err := c.Get(fmt.Sprintf("%s?id=%d.%d&ev=1", PathCharacteristics, DeviceAID, iid))
	if res == nil {
		return false, false, err
	}

	// read to the end also with an error status, the connection stays in use
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return false, false, err
	}
	if err = c.Conn.SetReadDeadline(time.Time{}); err != nil {
		return false, false, err
	}

	var v JSONCharacters
	if json.Unmarshal(data, &v) != nil {
		active, known = malformedEventState(data, iid)
		return active, known, nil
	}
	for _, char := range v.Value {
		if char.AID == DeviceAID && char.IID == iid {
			active, known = char.Event.(bool)
		}
	}
	return active, known, nil
}

var reEventState = regexp.MustCompile(`"ev"\s*:\s*(true|false)\b`)

// malformedEventState handles accessories (seen on an Aqara doorbell) that put the event state
// behind the characteristic instead of inside it:
//
//	{"characteristics":[{"aid":1,"iid":5,"value":null},"ev":true]}
//
// The answer has only the one requested characteristic, so the state is
// unambiguous if it occurs once.
func malformedEventState(data []byte, iid uint64) (active, known bool) {
	if !regexp.MustCompile(fmt.Sprintf(`"iid"\s*:\s*%d\b`, iid)).Match(data) {
		return false, false
	}
	m := reEventState.FindAllSubmatch(data, -1)
	if len(m) != 1 {
		return false, false
	}
	return string(m[0][1]) == "true", true
}

func (c *Client) eventsReader() {
	for {
		var res *http.Response
		if res, c.err = ReadResponse(c.reader, nil); c.err != nil {
			break
		}

		var body []byte
		if body, c.err = io.ReadAll(res.Body); c.err != nil {
			break
		}

		res.Body = io.NopCloser(bytes.NewReader(body))

		if res.Proto != ProtoEvent {
			c.res <- res
		} else if c.OnEvent != nil {
			c.OnEvent(res)
		}
	}

	close(c.res)
	close(c.done)
}

func (c *Client) GetAccessories() ([]*Accessory, error) {
	res, err := c.Get(PathAccessories)
	if err != nil {
		return nil, err
	}

	// important to read the body to the end, with chunked encoding
	// json.Decoder can leave the last chunk for the next request
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}

	var v JSONAccessories
	if err = json.Unmarshal(data, &v); err != nil {
		return nil, err
	}

	return v.Value, nil
}

func (c *Client) GetFirstAccessory() (*Accessory, error) {
	accs, err := c.GetAccessories()
	if err != nil {
		return nil, err
	}
	if len(accs) == 0 {
		return nil, errors.New("hap: GetAccessories zero answer")
	}
	return accs[0], nil
}

func (c *Client) GetCharacters(query string) ([]JSONCharacter, error) {
	res, err := c.Get(PathCharacteristics + "?id=" + query)
	if err != nil {
		return nil, err
	}

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}

	var v JSONCharacters
	if err = json.Unmarshal(data, &v); err != nil {
		return nil, err
	}
	return v.Value, nil
}

func (c *Client) GetCharacter(char *Character) error {
	query := fmt.Sprintf("%d.%d", DeviceAID, char.IID)
	chars, err := c.GetCharacters(query)
	if err != nil {
		return err
	}
	char.Value = chars[0].Value
	return nil
}

func (c *Client) PutCharacters(characters ...*Character) error {
	var v JSONCharacters
	for i, char := range characters {
		v.Value = append(v.Value, JSONCharacter{
			AID:   1,
			IID:   char.IID,
			Value: char.Value,
		})
		characters[i] = char
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}

	res, err := c.Put(PathCharacteristics, MimeJSON, bytes.NewReader(body))
	if err != nil {
		return err
	}

	_, _ = io.ReadAll(res.Body) // important to "clear" body

	return nil
}

func (c *Client) GetImage(width, height int) ([]byte, error) {
	s := fmt.Sprintf(
		`{"image-width":%d,"image-height":%d,"resource-type":"image","reason":0}`,
		width, height,
	)
	res, err := c.Post(PathResource, MimeJSON, bytes.NewBufferString(s))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(res.Body)
}

func (c *Client) LocalIP() string {
	if c.Conn == nil {
		return ""
	}
	addr := c.Conn.LocalAddr().(*net.TCPAddr)
	return addr.IP.String()
}

func DecodeKey(s string) []byte {
	if s == "" {
		return nil
	}
	data, err := hex.DecodeString(s)
	if err != nil {
		return nil
	}
	return data
}
