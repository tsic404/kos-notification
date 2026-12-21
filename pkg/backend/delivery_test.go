package backend

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

const deliverySecret = "one-attempt-credential-value"

// deliveryFixture is the in-memory control plane the delivery tests read and
// write.
type deliveryFixture struct {
	now           time.Time
	subscriptions []notification.SubscriptionState
	channels      map[string]notification.Channel
	events        []notification.Event
	states        map[notification.ObjectRef]notification.ObjectState
	records       []notification.Record
	recordVersion uint64
	resolver      notification.IPResolver
	dialContext   func(ctx context.Context, network, addr string) (net.Conn, error)
	rootCAs       *x509.CertPool
	// eventNamespaces records the namespaces the last round asked the event
	// source for, so a test can assert the read was scoped rather than
	// cluster-wide (KOSD-C-118).
	eventNamespaces []string
}

// newDeliveryFixture returns one established subscription to a webhook.
func newDeliveryFixture(now time.Time, endpoint string) *deliveryFixture {
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	fixture := &deliveryFixture{
		now: now,
		channels: map[string]notification.Channel{
			"hooks": {
				Name: "hooks", Type: notification.ChannelTypeWebhook, Endpoint: endpoint,
				UID: "channel-uid", ConfigVersion: "17.0",
			},
		},
		events: []notification.Event{{
			UID: "event-uid:shop.1", ResourceVersion: "1", Name: "shop.1",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: now.Add(-time.Minute),
		}},
		states: map[notification.ObjectRef]notification.ObjectState{},
		resolver: resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
			return []net.IP{net.ParseIP("8.8.8.8")}, nil
		}),
		dialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("no receiver configured")
		},
	}
	fixture.subscriptions = []notification.SubscriptionState{{
		Name: "apps", UID: "subscription-uid:apps",
		Spec: notification.SubscriptionSpec{
			Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
		},
		CreatedAt: now.Add(-time.Hour),
	}}
	return fixture
}

// Subscriptions lists the established subscriptions.
func (f *deliveryFixture) Subscriptions(context.Context) ([]notification.SubscriptionState, error) {
	return append([]notification.SubscriptionState(nil), f.subscriptions...), nil
}

// Channel reads one channel.
func (f *deliveryFixture) Channel(_ context.Context, name string) (notification.Channel, bool, error) {
	channel, found := f.channels[name]
	return channel, found, nil
}

// ChannelByUID reads one channel by its immutable UID.
func (f *deliveryFixture) ChannelByUID(_ context.Context, uid string) (notification.Channel, bool, error) {
	for _, channel := range f.channels {
		if channel.UID == uid {
			return channel, true, nil
		}
	}
	return notification.Channel{}, false, nil
}

// RecentEvents reads the event window for the namespaces the round named.
func (f *deliveryFixture) RecentEvents(_ context.Context, namespaces []string) ([]notification.Event, error) {
	f.eventNamespaces = append([]string(nil), namespaces...)
	events := []notification.Event{}
	for _, event := range f.events {
		if slices.Contains(namespaces, event.Source.Namespace) {
			events = append(events, event)
		}
	}
	return events, nil
}

// ObjectState reads one source's observed state.
func (f *deliveryFixture) ObjectState(_ context.Context, ref notification.ObjectRef) (notification.ObjectState, bool, error) {
	state, found := f.states[ref]
	return state, found, nil
}

// Records lists one target's records.
func (f *deliveryFixture) Records(_ context.Context, query notification.RecordQuery) ([]notification.Record, error) {
	records := []notification.Record{}
	for _, record := range f.records {
		if query.TriggerUID != "" && record.Spec.TriggerUID != query.TriggerUID {
			continue
		}
		if query.SourceEventUID != "" && record.Spec.SourceEventUID != query.SourceEventUID {
			continue
		}
		if query.ChannelUID != "" && record.Spec.ChannelUID != query.ChannelUID {
			continue
		}
		if query.Channel != "" && record.Spec.Channel != query.Channel {
			continue
		}
		if query.SubscriptionUID != "" && record.Spec.SubscriptionUID != query.SubscriptionUID {
			continue
		}
		if query.Subscription != "" && record.Spec.Subscription != query.Subscription {
			continue
		}
		if query.Source != (notification.ObjectRef{}) && record.Spec.Source != query.Source {
			continue
		}
		records = append(records, record)
	}
	return records, nil
}

// CreateRecord stores one attempt, refusing a repeated name.
func (f *deliveryFixture) CreateRecord(_ context.Context, record notification.Record) (notification.Record, error) {
	for _, stored := range f.records {
		if stored.Name == record.Name {
			return record, notification.ErrRecordExists
		}
	}
	f.recordVersion++
	record.ResourceVersion = strconv.FormatUint(f.recordVersion, 10)
	f.records = append(f.records, record)
	return record, nil
}

// UpdateRecord completes an attempt record the controller persisted first.
func (f *deliveryFixture) UpdateRecord(_ context.Context, record notification.Record) (notification.Record, error) {
	for index := range f.records {
		if f.records[index].Name == record.Name {
			if record.ResourceVersion == "" || record.ResourceVersion != f.records[index].ResourceVersion {
				return record, notification.ErrRecordConflict
			}
			f.recordVersion++
			record.ResourceVersion = strconv.FormatUint(f.recordVersion, 10)
			f.records[index] = record
			return record, nil
		}
	}
	return record, errors.New("record not stored")
}

// grantStub is one scripted credential source.
type grantStub struct {
	grant notification.CredentialGrant
	err   error
	calls int
}

// Grant returns the scripted grant.
func (g *grantStub) Grant(context.Context, notification.Channel) (notification.CredentialGrant, bool, error) {
	g.calls++
	if g.err != nil {
		return notification.CredentialGrant{}, false, g.err
	}
	return g.grant, true, nil
}

// Secret is never used by the controller when Grant is available.
func (g *grantStub) Secret(context.Context, string) (string, bool, error) {
	return "", false, errors.New("the grant source is read through Grant")
}

// newDeliveryController wires the product controller to the fixture.
func newDeliveryController(f *deliveryFixture, grants notification.SecretSource, log *slog.Logger) *notification.Controller {
	clock := func() time.Time { return f.now }
	return &notification.Controller{
		Subscriptions: f,
		Channels:      f,
		Events:        f,
		States:        f,
		Secrets:       grants,
		Records:       f,
		Sender: WebhookSender{
			Now: clock, Resolver: f.resolver, DialContext: f.dialContext, RootCAs: f.rootCAs,
		},
		Now: clock,
		Log: log,
	}
}

// resolverFunc adapts one function to notification.IPResolver.
type resolverFunc func(ctx context.Context, network, host string) ([]net.IP, error)

func (f resolverFunc) LookupIP(ctx context.Context, network, host string) ([]net.IP, error) {
	return f(ctx, network, host)
}

// receiver is a local TLS server standing in for a public webhook endpoint.
type receiver struct {
	address  string
	requests atomic.Int32
	server   *http.Server
	listener net.Listener
}

func startReceiver(t *testing.T, authority *testAuthority, dnsNames ...string) *receiver {
	t.Helper()
	certificate := authority.issueForHosts(t, "receiver", dnsNames)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := &http.Server{
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{certificate},
		},
		ErrorLog: log.New(io.Discard, "", 0),
	}
	receiver := &receiver{address: listener.Addr().String(), server: server, listener: listener}
	go func() { _ = server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return receiver
}

// handle installs the receiver's handler.
func (r *receiver) handle(handler http.Handler) {
	r.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		r.requests.Add(1)
		handler.ServeHTTP(w, request)
	})
}

// dialer returns a DialContext that records the verified address and connects
// to the local receiver.
func (r *receiver) dialer(dialed *[]string) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if dialed != nil {
			*dialed = append(*dialed, addr)
		}
		return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", r.address)
	}
}

// scriptedCredentialClient returns a credential client whose transport is the
// supplied script, so request and answer handling is tested without a socket.
func scriptedCredentialClient(t *testing.T, transport http.RoundTripper) *CredentialUseClient {
	t.Helper()
	client, err := NewCredentialUseClient("https://control-plane.example.test", &tls.Config{MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatalf("build the credential client: %v", err)
	}
	client.http = &http.Client{Transport: transport}
	return client
}

// credentialAnswerJSON renders one valid echo for a scripted transport.
func credentialAnswerJSON(t *testing.T, request CredentialUseRequest, secret string) string {
	t.Helper()
	encoded, err := json.Marshal(credentialAnswer(request, secret))
	if err != nil {
		t.Fatalf("encode the credential answer: %v", err)
	}
	return string(encoded)
}

// credentialResponse builds one valid credential answer with the cache
// directive the contract fixes.
func credentialResponse(t *testing.T, request CredentialUseRequest, secret string) *http.Response {
	t.Helper()
	resp := httpResponse(http.StatusOK, credentialAnswerJSON(t, request, secret))
	resp.Header.Set("Content-Type", "application/json")
	resp.Header.Set("Cache-Control", "no-store")
	return resp
}

// TestDelivery__writes_a_delivered_record_for_an_accepted_send verifies one accepted send writes the
// attempt's record with no reason (NOTIFY-C-3).
func TestDelivery__writes_a_delivered_record_for_an_accepted_send(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	var received notification.Message
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if got := "https://" + request.Host + request.URL.RequestURI(); got != fixture.channels["hooks"].Endpoint {
			t.Errorf("the send went to %q, want the channel endpoint", got)
		}
		if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
			t.Errorf("decode the message: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	var dialed []string
	fixture.resolver = resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
		return []net.IP{net.ParseIP("8.8.8.8")}, nil
	})
	fixture.dialContext = server.dialer(&dialed)
	fixture.rootCAs = authority.pool(t)
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	var logs bytes.Buffer
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&logs, nil)))

	report, err := controller.Sync(context.Background())
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if report.Delivered != 1 || report.Attempts != 1 {
		t.Fatalf("the round reports %+v, want one delivered attempt", report)
	}
	if len(fixture.records) != 1 {
		t.Fatalf("the attempt wrote %d records, want 1", len(fixture.records))
	}
	record := fixture.records[0]
	if record.Spec.Attempt != 1 || record.Spec.Result != notification.ResultDelivered || record.Spec.Reason != "" {
		t.Fatalf("the record reads attempt %d result %q reason %q",
			record.Spec.Attempt, record.Spec.Result, record.Spec.Reason)
	}
	message := received
	triggerUID := expectedTriggerUID("event-uid:shop.1", "subscription-uid:apps")
	if message.TriggerUID != triggerUID || message.SourceUID != "source-uid:shop" {
		t.Errorf("the channel received %+v, want trigger %q of source-uid:shop", message, triggerUID)
	}
	if len(dialed) != 1 || dialed[0] != "8.8.8.8:443" {
		t.Errorf("the sender dialed %v, want the verified public address", dialed)
	}
	if record.Spec.TriggerUID != triggerUID || record.Spec.SourceEventUID != "event-uid:shop.1" ||
		record.Spec.SourceUID != "source-uid:shop" || record.Spec.ChannelUID != "channel-uid" ||
		record.Spec.SubscriptionUID != "subscription-uid:apps" || record.Spec.AttemptUID == "" {
		t.Errorf("the record identity is incomplete: %+v", record.Spec)
	}
	if !slices.Equal(record.Spec.TriggerChannelUIDs, []string{"channel-uid"}) {
		t.Errorf("the record snapshot is %v", record.Spec.TriggerChannelUIDs)
	}
	assertNoCredential(t, fixture.records, logs.String())
}

// TestDelivery__records_each_credential_failure_code_and_stops_at_the_bound verifies every credential failure
// code becomes the record reason and the delivery retries to the bound
// (NOTIFY-C-4, NOTIFY-C-12).
func TestDelivery__records_each_credential_failure_code_and_stops_at_the_bound(t *testing.T) {
	codes := []string{
		CodeCredentialUseForbidden,
		CodeCredentialRequestInvalid,
		CodeCredentialAttemptClosed,
		CodeCredentialChannelNotDeliverable,
		CodeCredentialTargetMismatch,
		CodeChannelCredentialMissing,
		CodeCredentialUseUnavailable,
	}
	for _, code := range codes {
		t.Run(code, func(t *testing.T) {
			now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
			var hits atomic.Int32
			fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
			fixture.dialContext = func(context.Context, string, string) (net.Conn, error) {
				hits.Add(1)
				return nil, errors.New("a failed credential must not dial")
			}
			grants := &grantStub{err: &CredentialError{
				Code: code, StatusCode: http.StatusForbidden, cause: errors.New("detail"),
			}}
			var logs bytes.Buffer
			controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&logs, nil)))

			rounds := syncUntilSettled(t, controller, fixture)
			if len(fixture.records) != notification.DefaultMaxAttempts {
				t.Fatalf("the failed delivery wrote %d records, want the bound %d",
					len(fixture.records), notification.DefaultMaxAttempts)
			}
			if rounds > notification.DefaultMaxAttempts+1 {
				t.Errorf("the delivery took %d rounds to settle", rounds)
			}
			for _, record := range fixture.records {
				if record.Spec.Result != notification.ResultFailed {
					t.Errorf("attempt %d result is %q, want failed", record.Spec.Attempt, record.Spec.Result)
				}
				if record.Spec.Reason != code {
					t.Errorf("attempt %d reason is %q, want the code %q", record.Spec.Attempt, record.Spec.Reason, code)
				}
			}
			if hits.Load() != 0 {
				t.Errorf("a failed credential request dialed the channel %d times", hits.Load())
			}
			if grants.calls != notification.DefaultMaxAttempts {
				t.Errorf("the delivery requested %d grants, want %d", grants.calls, notification.DefaultMaxAttempts)
			}
			settled := len(fixture.records)
			for range 3 {
				if _, err := controller.Sync(context.Background()); err != nil {
					t.Fatalf("replay the settled round: %v", err)
				}
			}
			if len(fixture.records) != settled {
				t.Fatalf("the settled delivery retried %d more times", len(fixture.records)-settled)
			}
			assertNoCredential(t, fixture.records, logs.String())
		})
	}
}

// TestDelivery__records_the_destination_response_code_as_the_reason verifies a
// non-2xx destination answer records webhook_http_rejected (NOTIFY-C-12,
// NOTIFY-ADR-001).
func TestDelivery__records_the_destination_response_code_as_the_reason(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	fixture.dialContext = server.dialer(nil)
	fixture.rootCAs = authority.pool(t)
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	var logs bytes.Buffer
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&logs, nil)))
	syncUntilSettled(t, controller, fixture)
	for _, record := range fixture.records {
		if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != notification.ReasonWebhookHTTPRejected {
			t.Errorf("attempt %d reads %q/%q, want failed/%s",
				record.Spec.Attempt, record.Spec.Result, record.Spec.Reason, notification.ReasonWebhookHTTPRejected)
		}
	}
	assertNoCredential(t, fixture.records, logs.String())
}

// TestDelivery__records_a_transport_failure_as_webhook_transport_failed verifies
// an unreachable destination reads webhook_transport_failed (NOTIFY-C-12,
// NOTIFY-ADR-001).
func TestDelivery__records_a_transport_failure_as_webhook_transport_failed(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://unreachable.example.test/notify")
	fixture.dialContext = func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("dial tcp: connection refused")
	}
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	controller := newDeliveryController(fixture, grants, nil)
	syncUntilSettled(t, controller, fixture)
	for _, record := range fixture.records {
		if record.Spec.Reason != notification.ReasonWebhookTransportFailed {
			t.Errorf("attempt %d reason is %q, want %q", record.Spec.Attempt, record.Spec.Reason, notification.ReasonWebhookTransportFailed)
		}
	}
}

// TestDelivery__refuses_an_expired_grant_before_the_send verifies a grant that expired before the send
// is never used (NOTIFY-C-11, NOTIFY-C-12).
func TestDelivery__refuses_an_expired_grant_before_the_send(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	var hits atomic.Int32
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.dialContext = func(context.Context, string, string) (net.Conn, error) {
		hits.Add(1)
		return nil, errors.New("an expired grant must not dial")
	}
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(-time.Second),
	}}
	controller := newDeliveryController(fixture, grants, nil)
	syncUntilSettled(t, controller, fixture)
	for _, record := range fixture.records {
		if record.Spec.Reason != CodeCredentialAttemptExpired {
			t.Errorf("attempt %d reason is %q, want %q", record.Spec.Attempt, record.Spec.Reason, CodeCredentialAttemptExpired)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("an expired grant sent %d channel requests", hits.Load())
	}
}

// TestDelivery__stops_when_the_grant_expires_during_dns verifies a grant that
// lapses while DNS is resolving aborts before dialing and records
// credential_attempt_expired (NOTIFY-C-11, NOTIFY-C-12).
func TestDelivery__stops_when_the_grant_expires_during_dns(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	deadline := now.Add(30 * time.Second)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	var dials atomic.Int32
	fixture.dialContext = func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("a grant that expired during DNS must not dial")
	}
	fixture.resolver = resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
		fixture.now = deadline
		return []net.IP{net.ParseIP("8.8.8.8")}, nil
	})
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: deadline,
	}}
	controller := newDeliveryController(fixture, grants, nil)
	report, err := controller.Sync(context.Background())
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if report.Failed != 1 || report.Delivered != 0 {
		t.Fatalf("the round reports %+v, want one failed attempt", report)
	}
	if len(fixture.records) != 1 || fixture.records[0].Spec.Reason != CodeCredentialAttemptExpired {
		t.Fatalf("the record reads %+v, want reason %s", fixture.records, CodeCredentialAttemptExpired)
	}
	if dials.Load() != 0 {
		t.Fatalf("a grant that expired during DNS dialed %d times, want 0", dials.Load())
	}
}

// handshakeFinishConn watches the client's outgoing TLS records and calls
// onFinished once the client has written ChangeCipherSpec and its Finished
// record, so a case can expire the grant after certificate verification and
// before the authenticated HTTP request is written.
type handshakeFinishConn struct {
	net.Conn
	onFinished func()
	buffer     []byte
	sawCCS     bool
	fired      bool
}

func (c *handshakeFinishConn) Write(data []byte) (int, error) {
	n, err := c.Conn.Write(data)
	if n > 0 && !c.fired {
		c.buffer = append(c.buffer, data[:n]...)
		c.inspect()
	}
	return n, err
}

func (c *handshakeFinishConn) inspect() {
	for !c.fired && len(c.buffer) >= 5 {
		recordType := c.buffer[0]
		length := int(binary.BigEndian.Uint16(c.buffer[3:5]))
		if len(c.buffer) < 5+length {
			return
		}
		c.buffer = c.buffer[5+length:]
		if recordType == 0x14 {
			c.sawCCS = true
			continue
		}
		if c.sawCCS && (recordType == 0x16 || recordType == 0x17) {
			c.fired = true
			c.onFinished()
		}
	}
}

// TestDelivery__stops_when_the_grant_expires_after_tls_verification verifies a
// grant that lapses once the client has verified the receiver's certificate
// and completed the TLS handshake, before the authenticated request is
// written, reaches the receiver with zero HTTP requests and records
// credential_attempt_expired (NOTIFY-C-11, NOTIFY-C-12).
func TestDelivery__stops_when_the_grant_expires_after_tls_verification(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	deadline := now.Add(30 * time.Second)
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	handshakeFinished := false
	fixture.dialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", server.address)
		if err != nil {
			return nil, err
		}
		return &handshakeFinishConn{
			Conn: conn,
			onFinished: func() {
				handshakeFinished = true
				fixture.now = deadline
			},
		}, nil
	}
	fixture.rootCAs = authority.pool(t)
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: deadline,
	}}
	controller := newDeliveryController(fixture, grants, nil)
	report, err := controller.Sync(context.Background())
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if report.Failed != 1 || report.Delivered != 0 {
		t.Fatalf("the round reports %+v, want one failed attempt", report)
	}
	if len(fixture.records) != 1 || fixture.records[0].Spec.Reason != CodeCredentialAttemptExpired {
		t.Fatalf("the record reads %+v, want reason %s", fixture.records, CodeCredentialAttemptExpired)
	}
	if !handshakeFinished {
		t.Fatal("the grant did not expire after the TLS handshake finished")
	}
	if server.requests.Load() != 0 {
		t.Fatalf("a grant that expired after TLS verification reached the receiver with %d requests, want 0",
			server.requests.Load())
	}
}

// TestDelivery__refuses_a_credential_answer_whose_cache_control_merely_contains_no_store
// verifies a Cache-Control value that only contains those bytes (such as
// x-no-store) is refused and the delivery has zero outbound requests
// (KOSD-C-114, NOTIFY-C-5).
func TestDelivery__refuses_a_credential_answer_whose_cache_control_merely_contains_no_store(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	var credentialRequests atomic.Int32
	client := scriptedCredentialClient(t, roundTripFunc(func(request *http.Request) (*http.Response, error) {
		credentialRequests.Add(1)
		var credentialRequest CredentialUseRequest
		if err := json.NewDecoder(request.Body).Decode(&credentialRequest); err != nil {
			t.Errorf("decode the credential request: %v", err)
		}
		response := credentialResponse(t, credentialRequest, deliverySecret)
		response.Header.Set("Cache-Control", "x-no-store")
		return response, nil
	}))
	credentials, err := NewChannelCredentials(client)
	if err != nil {
		t.Fatalf("build the credential source: %v", err)
	}
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	var dials atomic.Int32
	fixture.dialContext = func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("a refused credential must not dial")
	}
	var logs bytes.Buffer
	controller := newDeliveryController(fixture, credentials, slog.New(slog.NewTextHandler(&logs, nil)))
	report, err := controller.Sync(context.Background())
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if report.Failed != 1 || report.Delivered != 0 {
		t.Fatalf("the round reports %+v, want one failed attempt", report)
	}
	if len(fixture.records) != 1 || fixture.records[0].Spec.Reason != CodeCredentialUseUnavailable {
		t.Fatalf("the record reads %+v, want reason %s", fixture.records, CodeCredentialUseUnavailable)
	}
	if credentialRequests.Load() != 1 {
		t.Fatalf("the round requested %d credentials, want 1", credentialRequests.Load())
	}
	if dials.Load() != 0 {
		t.Fatalf("a refused credential dialed %d times, want 0", dials.Load())
	}
	assertNoCredential(t, fixture.records, logs.String())
}

// TestDelivery__keeps_peer_status_text_out_of_logs_and_records verifies a
// receiver-supplied reason phrase never reaches a log line or a record even
// though the whole SendError is logged (NOTIFY-C-5, NOTIFY-C-11).
func TestDelivery__keeps_peer_status_text_out_of_logs_and_records(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	const sensitive = "Receiver-Secret-Status-Text"
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("the receiver cannot hijack the response connection")
			return
		}
		conn, buffer, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack the response connection: %v", err)
			return
		}
		defer conn.Close()
		_, _ = buffer.WriteString("HTTP/1.1 502 " + sensitive + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		_ = buffer.Flush()
	}))
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.dialContext = server.dialer(nil)
	fixture.rootCAs = authority.pool(t)
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	var logs bytes.Buffer
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&logs, nil)))
	if _, err := controller.Sync(context.Background()); err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if len(fixture.records) != 1 ||
		fixture.records[0].Spec.Reason != notification.ReasonWebhookHTTPRejected {
		t.Fatalf("the record reads %+v, want reason %s", fixture.records, notification.ReasonWebhookHTTPRejected)
	}
	encoded, err := json.Marshal(fixture.records)
	if err != nil {
		t.Fatalf("encode the records: %v", err)
	}
	if strings.Contains(logs.String(), sensitive) {
		t.Fatalf("the log carries the peer status text: %s", logs.String())
	}
	if strings.Contains(string(encoded), sensitive) {
		t.Fatalf("the record carries the peer status text: %s", encoded)
	}
}

// TestDelivery__keeps_peer_parse_text_out_of_logs_and_records verifies a
// malformed response whose bytes carry receiver text is recorded as
// webhook_transport_failed and never reaches a log line or a record
// (NOTIFY-C-5, NOTIFY-C-12).
func TestDelivery__keeps_peer_parse_text_out_of_logs_and_records(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	const sensitive = "Receiver-Secret-Parse-Text"
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("the receiver cannot hijack the response connection")
			return
		}
		conn, buffer, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack the response connection: %v", err)
			return
		}
		defer conn.Close()
		_, _ = buffer.WriteString("NOTHTTP " + sensitive + "\r\n\r\n")
		_ = buffer.Flush()
	}))
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.dialContext = server.dialer(nil)
	fixture.rootCAs = authority.pool(t)
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	var logs bytes.Buffer
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&logs, nil)))
	if _, err := controller.Sync(context.Background()); err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if len(fixture.records) != 1 ||
		fixture.records[0].Spec.Reason != notification.ReasonWebhookTransportFailed {
		t.Fatalf("the record reads %+v, want reason %s", fixture.records, notification.ReasonWebhookTransportFailed)
	}
	encoded, err := json.Marshal(fixture.records)
	if err != nil {
		t.Fatalf("encode the records: %v", err)
	}
	if strings.Contains(logs.String(), sensitive) {
		t.Fatalf("the log carries the peer response text: %s", logs.String())
	}
	if strings.Contains(string(encoded), sensitive) {
		t.Fatalf("the record carries the peer response text: %s", encoded)
	}
}

// TestDelivery__records_a_redirect_as_the_response_code_and_does_not_follow
// verifies a redirect is recorded as webhook_http_rejected rather than followed
// (NOTIFY-C-11, NOTIFY-ADR-001).
func TestDelivery__records_a_redirect_as_the_response_code_and_does_not_follow(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if got := "https://" + request.Host + request.URL.RequestURI(); got != fixture.channels["hooks"].Endpoint {
			t.Errorf("the redirect was followed to %q", got)
		}
		http.Redirect(w, request, "https://elsewhere.example.test/next", http.StatusTemporaryRedirect)
	}))
	var dialed []string
	fixture.dialContext = server.dialer(&dialed)
	fixture.rootCAs = authority.pool(t)
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	controller := newDeliveryController(fixture, grants, nil)
	report, err := controller.Sync(context.Background())
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if report.Failed != 1 {
		t.Fatalf("the redirect reads %+v, want one failed attempt", report)
	}
	if reason := fixture.records[0].Spec.Reason; reason != notification.ReasonWebhookHTTPRejected {
		t.Fatalf("the redirect reason is %q, want %q", reason, notification.ReasonWebhookHTTPRejected)
	}
	if server.requests.Load() != 1 || len(dialed) != 1 {
		t.Fatalf("the sender issued %d requests and %d dials, want one to the original endpoint",
			server.requests.Load(), len(dialed))
	}
}

// TestDelivery__requests_a_fresh_credential_for_each_attempt verifies the credential request is
// made before each send, names the channel identity, and gets a fresh attempt
// id per try (NOTIFY-C-10, NOTIFY-C-11).
func TestDelivery__requests_a_fresh_credential_for_each_attempt(t *testing.T) {
	var mutex sync.Mutex
	requests := []CredentialUseRequest{}
	client := scriptedCredentialClient(t, roundTripFunc(func(request *http.Request) (*http.Response, error) {
		credentialRequest := CredentialUseRequest{}
		if err := json.NewDecoder(request.Body).Decode(&credentialRequest); err != nil {
			t.Errorf("decode the credential request: %v", err)
		}
		mutex.Lock()
		requests = append(requests, credentialRequest)
		mutex.Unlock()
		return credentialResponse(t, credentialRequest, deliverySecret), nil
	}))

	now := time.Now().UTC().Add(-time.Minute)
	var attempts atomic.Int32
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	fixture.dialContext = server.dialer(nil)
	fixture.rootCAs = authority.pool(t)

	credentials, err := NewChannelCredentials(client)
	if err != nil {
		t.Fatalf("build the credential source: %v", err)
	}
	var logs bytes.Buffer
	controller := newDeliveryController(fixture, credentials, slog.New(slog.NewTextHandler(&logs, nil)))
	syncUntilSettled(t, controller, fixture)

	if len(fixture.records) != 2 {
		t.Fatalf("the delivery wrote %d records, want 2", len(fixture.records))
	}
	sort.Slice(fixture.records, func(left, right int) bool {
		return fixture.records[left].Spec.Attempt < fixture.records[right].Spec.Attempt
	})
	if first := fixture.records[0]; first.Spec.Result != notification.ResultFailed ||
		first.Spec.Reason != notification.ReasonWebhookHTTPRejected {
		t.Errorf("the first attempt reads %q/%q, want failed/%s",
			first.Spec.Result, first.Spec.Reason, notification.ReasonWebhookHTTPRejected)
	}
	if second := fixture.records[1]; second.Spec.Result != notification.ResultDelivered || second.Spec.Reason != "" {
		t.Errorf("the second attempt reads %q/%q, want delivered", second.Spec.Result, second.Spec.Reason)
	}

	mutex.Lock()
	defer mutex.Unlock()
	if len(requests) != 2 {
		t.Fatalf("the delivery requested %d grants, want one per attempt", len(requests))
	}
	if requests[0].AttemptID == requests[1].AttemptID {
		t.Fatalf("both attempts used the same attempt id %q", requests[0].AttemptID)
	}
	for _, request := range requests {
		if request.ChannelUID != "channel-uid" || request.ConfigVersion != "17.0" ||
			request.Destination != fixture.channels["hooks"].Endpoint {
			t.Errorf("the credential request names %+v", request)
		}
	}
	assertNoCredential(t, fixture.records, logs.String())
}

// assertNoCredential verifies no observable record or log line carries the
// attempt's credential (NOTIFY-C-5).
func assertNoCredential(t *testing.T, records []notification.Record, logs string) {
	t.Helper()
	encoded, err := json.Marshal(records)
	if err != nil {
		t.Fatalf("encode the records: %v", err)
	}
	if strings.Contains(string(encoded), deliverySecret) {
		t.Errorf("a delivery record carries the credential: %s", encoded)
	}
	if strings.Contains(logs, deliverySecret) {
		t.Errorf("the delivery log carries the credential: %s", logs)
	}
}

// syncUntilSettled runs rounds until one adds no record.
func syncUntilSettled(t *testing.T, controller *notification.Controller, fixture *deliveryFixture) int {
	t.Helper()
	for round := range notification.DefaultMaxAttempts * 3 {
		before := len(fixture.records)
		if _, err := controller.Sync(context.Background()); err != nil {
			t.Fatalf("delivery round %d: %v", round+1, err)
		}
		if len(fixture.records) == before {
			return round + 1
		}
	}
	t.Fatalf("the delivery did not settle in %d rounds", notification.DefaultMaxAttempts*3)
	return 0
}

// TestSync__reads_events_from_the_subscribed_namespaces_only pins the scoped
// event read: a round asks the source for the namespaces its subscriptions name
// and never for a cluster-wide list, so a cluster-scoped source contributes no
// namespace instead of widening the read.
func TestSync__reads_events_from_the_subscribed_namespaces_only(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.subscriptions = append(fixture.subscriptions,
		notification.SubscriptionState{
			Name: "team",
			Spec: notification.SubscriptionSpec{
				Source:   notification.ObjectRef{Kind: notification.KindApplication, Namespace: "team-a", Name: "blog"},
				Channels: []string{"hooks"},
			},
			CreatedAt: now.Add(-time.Hour),
		},
		notification.SubscriptionState{
			Name: "cluster",
			Spec: notification.SubscriptionSpec{
				Source:   notification.ObjectRef{Kind: "Provider", Name: "cloud"},
				Channels: []string{"hooks"},
			},
			CreatedAt: now.Add(-time.Hour),
		},
	)
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))

	if _, err := controller.Sync(context.Background()); err != nil {
		t.Fatalf("run the round: %v", err)
	}
	if want := []string{"apps", "team-a"}; !slices.Equal(fixture.eventNamespaces, want) {
		t.Fatalf("the round read events in %v, want %v and never the whole cluster", fixture.eventNamespaces, want)
	}
}

// TestSync__creates_a_record_when_the_source_names_its_group pins the whole
// round: a subscription whose source carries its API group (even stored as the
// apiVersion it was read from) matches the observed event, delivers once and
// leaves the delivery record instead of stopping before the send (NOTIFY-C-2,
// NOTIFY-C-3).
func TestSync__creates_a_record_when_the_source_names_its_group(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	authority := newTestAuthority(t)
	server := startReceiver(t, authority, "hooks.example.test")
	server.handle(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	fixture.dialContext = server.dialer(nil)
	fixture.rootCAs = authority.pool(t)
	fixture.subscriptions[0].Spec.Source = notification.ObjectRef{
		APIGroup:  notification.SourceGroup + "/v1beta1",
		Kind:      notification.KindApplication,
		Namespace: "apps", Name: "shop",
	}
	// The event carries the canonical form the adapter projects.
	fixture.events[0].Source = notification.ObjectRef{
		Kind: notification.KindApplication, Namespace: "apps", Name: "shop",
	}
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))

	report, err := controller.Sync(context.Background())
	if err != nil {
		t.Fatalf("run the round: %v", err)
	}
	if len(report.Problems) != 0 {
		t.Fatalf("the round reports %v, want none", report.Problems)
	}
	if report.Delivered != 1 {
		t.Fatalf("the round delivers %d, want one", report.Delivered)
	}
	if len(fixture.records) != 1 {
		t.Fatalf("the round wrote %d records, want one", len(fixture.records))
	}
	if result := fixture.records[0].Spec.Result; result != notification.ResultDelivered {
		t.Fatalf("the record reads %q, want a delivered attempt", result)
	}
}
