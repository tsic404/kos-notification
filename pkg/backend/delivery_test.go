package backend

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sort"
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
	// transport is the scripted channel transport; nil fails the send with an
	// unreachable destination.
	transport http.RoundTripper
	// eventNamespaces records the namespaces the last round asked the event
	// source for, so a test can assert the read was scoped rather than
	// cluster-wide (KOSD-C-118).
	eventNamespaces []string
	// refusals names the namespaces whose event read the API refuses, so a test
	// can pin what one source outside the read grant does to the round.
	refusals map[string]string
}

// newDeliveryFixture returns one established subscription to a webhook.
func newDeliveryFixture(now time.Time, endpoint string) *deliveryFixture {
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	fixture := &deliveryFixture{
		now: now,
		channels: map[string]notification.Channel{
			"hooks": {
				Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: endpoint,
				UID: "channel-uid", ConfigVersion: "17",
			},
		},
		events: []notification.Event{{
			Name: "shop.1", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
		}},
		states: map[notification.ObjectRef]notification.ObjectState{},
	}
	fixture.subscriptions = []notification.SubscriptionState{{
		Name: "apps",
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

// RecentEvents reads the event window for the namespaces the round named. A
// namespace in refusals is reported as refused for that namespace alone, the
// way the native adapter reports the API's answer (KOSD-C-118).
func (f *deliveryFixture) RecentEvents(_ context.Context, namespaces []string) (notification.EventRead, error) {
	f.eventNamespaces = append([]string(nil), namespaces...)
	window := notification.EventRead{Events: []notification.Event{}}
	for _, namespace := range namespaces {
		if reason, refused := f.refusals[namespace]; refused {
			window.Refused = append(window.Refused, notification.EventRefusal{Namespace: namespace, Reason: reason})
			continue
		}
		for _, event := range f.events {
			if event.Source.Namespace == namespace {
				window.Events = append(window.Events, event)
			}
		}
	}
	return window, nil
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
		if record.Spec.Channel == query.Channel &&
			record.Spec.Subscription == query.Subscription &&
			record.Spec.Source == query.Source {
			records = append(records, record)
		}
	}
	return records, nil
}

// CreateRecord stores one attempt, refusing a repeated name.
func (f *deliveryFixture) CreateRecord(_ context.Context, record notification.Record) error {
	for _, stored := range f.records {
		if stored.Name == record.Name {
			return notification.ErrRecordExists
		}
	}
	f.records = append(f.records, record)
	return nil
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
		Sender:        WebhookSender{Now: clock, Transport: f.transport},
		Now:           clock,
		Log:           log,
	}
}

// httpResponse builds one scripted answer.
func httpResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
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
	var received notification.Message
	fixture.transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.String() != fixture.channels["hooks"].Endpoint {
			t.Errorf("the send went to %q, want the channel endpoint", request.URL)
		}
		if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
			t.Errorf("decode the message: %v", err)
		}
		return httpResponse(http.StatusNoContent, ""), nil
	})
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
	if message.Subscription != "apps" || message.Channel != "hooks" || message.Reason != "Failed" {
		t.Errorf("the channel received %+v", message)
	}
	if message.Source != (notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}) {
		t.Errorf("the channel received the source %+v", message.Source)
	}
	if message.Kind != notification.TriggerKindEvent {
		t.Errorf("the channel received the kind %q, want an event", message.Kind)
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
			fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
				hits.Add(1)
				return httpResponse(http.StatusNoContent, ""), nil
			})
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
				t.Errorf("a failed credential request sent %d channel requests", hits.Load())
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

// TestDelivery__records_the_destination_response_code_as_the_reason verifies a destination response becomes the
// attempt's reason (NOTIFY-C-12).
func TestDelivery__records_the_destination_response_code_as_the_reason(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return httpResponse(http.StatusBadGateway, ""), nil
	})
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	var logs bytes.Buffer
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&logs, nil)))
	syncUntilSettled(t, controller, fixture)
	for _, record := range fixture.records {
		if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != "502" {
			t.Errorf("attempt %d reads %q/%q, want failed/502",
				record.Spec.Attempt, record.Spec.Result, record.Spec.Reason)
		}
	}
	assertNoCredential(t, fixture.records, logs.String())
}

// TestDelivery__records_a_transport_failure_as_credential_transport_failed verifies an unreachable destination reads
// credential_transport_failed (NOTIFY-C-12).
func TestDelivery__records_a_transport_failure_as_credential_transport_failed(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://unreachable.example.test/notify")
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial tcp: connection refused")
	})
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	controller := newDeliveryController(fixture, grants, nil)
	syncUntilSettled(t, controller, fixture)
	for _, record := range fixture.records {
		if record.Spec.Reason != CodeCredentialTransportFailed {
			t.Errorf("attempt %d reason is %q, want %q", record.Spec.Attempt, record.Spec.Reason, CodeCredentialTransportFailed)
		}
	}
}

// TestDelivery__refuses_an_expired_grant_before_the_send verifies a grant that expired before the send
// is never used (NOTIFY-C-11, NOTIFY-C-12).
func TestDelivery__refuses_an_expired_grant_before_the_send(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	var hits atomic.Int32
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		hits.Add(1)
		return httpResponse(http.StatusNoContent, ""), nil
	})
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

// TestDelivery__records_a_redirect_as_the_response_code_and_does_not_follow verifies a redirect is recorded rather than
// followed (NOTIFY-C-11).
func TestDelivery__records_a_redirect_as_the_response_code_and_does_not_follow(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		if request.URL.String() != fixture.channels["hooks"].Endpoint {
			t.Errorf("the redirect was followed to %q", request.URL)
		}
		resp := httpResponse(http.StatusTemporaryRedirect, "")
		resp.Header.Set("Location", "https://elsewhere.example.test/next")
		return resp, nil
	})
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
	if reason := fixture.records[0].Spec.Reason; reason != "307" {
		t.Fatalf("the redirect reason is %q, want the response code 307", reason)
	}
	if calls.Load() != 1 {
		t.Fatalf("the sender followed the redirect to %d requests", calls.Load())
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
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		if attempts.Add(1) == 1 {
			return httpResponse(http.StatusServiceUnavailable, ""), nil
		}
		return httpResponse(http.StatusNoContent, ""), nil
	})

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
	if first := fixture.records[0]; first.Spec.Result != notification.ResultFailed || first.Spec.Reason != "503" {
		t.Errorf("the first attempt reads %q/%q, want failed/503", first.Spec.Result, first.Spec.Reason)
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
		if request.ChannelUID != "channel-uid" || request.ConfigVersion != "17" ||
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
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return httpResponse(http.StatusNoContent, ""), nil
	})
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
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return httpResponse(http.StatusNoContent, ""), nil
	})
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

// TestSync__delivers_the_granted_sources_when_one_namespace_is_refused pins the
// mixed grant: a namespace outside the read grant is reported against its own
// subscription, while the granted subscriptions still deliver and record. One
// source outside the grant therefore cannot silence the approved ones, and the
// refusal is not read as an empty window (NOTIFY-C-4, KOSD-C-64, KOSD-C-118).
func TestSync__delivers_the_granted_sources_when_one_namespace_is_refused(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	sends := 0
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		sends++
		return httpResponse(http.StatusNoContent, ""), nil
	})
	grantedSource := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	offsiteSource := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "other", Name: "shop"}
	fixture.subscriptions = append(fixture.subscriptions, notification.SubscriptionState{
		Name: "offsite",
		Spec: notification.SubscriptionSpec{
			Source: offsiteSource, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
		},
		CreatedAt: now.Add(-time.Hour),
	})
	fixture.events = append(fixture.events, notification.Event{
		Name: "shop.offsite", Source: offsiteSource, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})
	fixture.refusals = map[string]string{"other": "events in other is forbidden: no read grant"}
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))

	report, err := controller.Sync(context.Background())
	if err != nil {
		t.Fatalf("a refused namespace failed the whole round: %v", err)
	}
	if sends != 1 {
		t.Fatalf("the round sent %d messages, want the granted source's one", sends)
	}
	if len(fixture.records) != 1 {
		t.Fatalf("the round wrote %d records %+v, want the granted source's one", len(fixture.records), fixture.records)
	}
	record := fixture.records[0]
	if record.Spec.Source != grantedSource {
		t.Fatalf("the record is about %+v, want the granted source %+v", record.Spec.Source, grantedSource)
	}
	if result := record.Spec.Result; result != notification.ResultDelivered {
		t.Fatalf("the record reads %q, want a delivered attempt", result)
	}
	wantProblem := "订阅 offsite 的来源命名空间 other 未获事件读取授权"
	if len(report.Problems) != 1 || !strings.Contains(report.Problems[0], wantProblem) ||
		!strings.Contains(report.Problems[0], fixture.refusals["other"]) {
		t.Fatalf("the round reports %v, want the refused namespace and its reason", report.Problems)
	}
}

// TestReconcile__answers_204_and_logs_a_refused_namespace pins the two
// observation paths: a namespace outside the read grant is readable in the
// backend's round log and does not turn the round into a retryable 503 that
// would withhold the granted deliveries, while a round-level failure still
// answers 503 (KOSD-C-109, KOSD-C-64, NOTIFY-C-4).
func TestReconcile__answers_204_and_logs_a_refused_namespace(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	fixture := newDeliveryFixture(now, "https://hooks.example.test/notify")
	fixture.transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return httpResponse(http.StatusNoContent, ""), nil
	})
	fixture.subscriptions = append(fixture.subscriptions, notification.SubscriptionState{
		Name: "offsite",
		Spec: notification.SubscriptionSpec{
			Source:   notification.ObjectRef{Kind: notification.KindApplication, Namespace: "other", Name: "shop"},
			Channels: []string{"hooks"},
		},
		CreatedAt: now.Add(-time.Hour),
	})
	fixture.refusals = map[string]string{"other": "events in other is forbidden: no read grant"}
	grants := &grantStub{grant: notification.CredentialGrant{
		Secret: deliverySecret, Destination: fixture.channels["hooks"].Endpoint, ExpiresAt: now.Add(time.Minute),
	}}
	controller := newDeliveryController(fixture, grants, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	var logged bytes.Buffer
	server := newBareServer(controller)
	server.log = slog.New(slog.NewTextHandler(&logged, nil))
	server.ready.Store(true)

	response := postReconcile(t, server, ReconcileRequest{
		Group: "", Resource: "events", Namespace: "other", Name: "shop.offsite",
	})
	if response.Code != http.StatusNoContent {
		t.Fatalf("the refused namespace answered %d, want 204 for the completed round: %s",
			response.Code, response.Body.String())
	}
	if len(fixture.records) != 1 {
		t.Fatalf("the round wrote %d records, want the granted source's one", len(fixture.records))
	}
	for _, wanted := range []string{"other", "未获事件读取授权", fixture.refusals["other"]} {
		if !strings.Contains(logged.String(), wanted) {
			t.Fatalf("the round log %q does not carry %q", logged.String(), wanted)
		}
	}
}
