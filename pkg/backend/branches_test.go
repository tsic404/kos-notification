package backend

// This file covers the backend branches the acceptance migration left open:
// the DynamicReader round paths (Subscriptions, Channel, ObjectState, Records,
// CreateRecord), the server readiness and TLS-configuration paths, and the
// credential/attempt error projections.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// subscriptionObject builds one stored subscription for the fake client.
func subscriptionObject(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindSubscription,
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
}

// channelObject builds one stored channel for the fake client.
func channelObject(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata":   map[string]any{"name": name, "uid": "uid-1", "resourceVersion": "7"},
		"spec":       spec,
	}}
}

// recordObject builds one stored delivery record for the fake client.
func recordObject(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindDeliveryRecord,
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
}

// TestSubscriptions__lists_and_sorts_by_name verifies the round's subscription
// read returns the established subscriptions sorted by name (NOTIFY-C-2).
func TestSubscriptions__lists_and_sorts_by_name(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{SubscriptionResource: "SubscriptionList"},
		subscriptionObject("zeta", map[string]any{"source": map[string]any{"kind": "Application"}}),
		subscriptionObject("alpha", map[string]any{"source": map[string]any{"kind": "Application"}}),
	)
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	states, err := reader.Subscriptions(context.Background())
	if err != nil {
		t.Fatalf("list subscriptions: %v", err)
	}
	if len(states) != 2 || states[0].Name != "alpha" || states[1].Name != "zeta" {
		t.Fatalf("states = %+v, want alpha then zeta", states)
	}
}

// TestSubscriptions__reports_a_list_failure verifies a list refusal surfaces as
// an error rather than an empty set.
func TestSubscriptions__reports_a_list_failure(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{SubscriptionResource: "SubscriptionList"})
	client.PrependReactor("list", "subscriptions", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "subscriptions"}, "", errors.New("denied"))
	})
	reader, _ := NewDynamicReader(client, nil)
	if _, err := reader.Subscriptions(context.Background()); err == nil {
		t.Fatal("the list failure was swallowed")
	}
}

// TestChannel__reports_an_unread_channel verifies a channel that cannot be read
// is an error, not a missing channel.
func TestChannel__reports_an_unread_channel(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	client.PrependReactor("get", "channels", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "channels"}, "", errors.New("denied"))
	})
	reader, _ := NewDynamicReader(client, nil)
	if _, found, err := reader.Channel(context.Background(), "hooks"); err == nil || found {
		t.Fatalf("Channel = found %v err %v, want an error and not found", found, err)
	}
}

// TestChannel__reads_not_found_as_missing verifies a deleted channel reads as
// not found, not an error.
func TestChannel__reads_not_found_as_missing(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	reader, _ := NewDynamicReader(client, nil)
	if _, found, err := reader.Channel(context.Background(), "missing"); err != nil || found {
		t.Fatalf("Channel = found %v err %v, want not found", found, err)
	}
}

// TestObjectState__reads_a_deleted_object_as_not_found verifies NOTIFY-C-2's
// deletion boundary: a deleted source reads as not found.
func TestObjectState__reads_a_deleted_object_as_not_found(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	reader, _ := NewDynamicReader(client, nil)
	ref := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	_, found, err := reader.ObjectState(context.Background(), ref)
	if err != nil {
		t.Fatalf("ObjectState = %v", err)
	}
	if found {
		t.Fatal("a deleted object read as found")
	}
}

// TestObjectState__reads_the_observed_conditions verifies the status projection
// reads the source's conditions (NOTIFY-C-2).
func TestObjectState__reads_the_observed_conditions(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": applicationGroup + "/v1beta1",
		"kind":       notification.KindApplication,
		"metadata":   map[string]any{"name": "shop", "namespace": "apps"},
		"status": map[string]any{
			"conditions": []any{map[string]any{"type": "Ready", "status": "True"}},
		},
	}}
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), obj)
	reader, _ := NewDynamicReader(client, nil)
	ref := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	state, found, err := reader.ObjectState(context.Background(), ref)
	if err != nil {
		t.Fatalf("ObjectState = %v", err)
	}
	if !found || len(state.Conditions) != 1 || state.Conditions[0].Type != "Ready" {
		t.Fatalf("state = %+v found %v, want one Ready condition", state, found)
	}
}

// TestRecords__filters_one_target verifies the record read returns only the
// records of the queried target (NOTIFY-C-3).
func TestRecords__filters_one_target(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{DeliveryRecordResource: "DeliveryRecordList"},
		recordObject("r1", map[string]any{"channel": "hooks", "subscription": "sub", "source": map[string]any{"kind": "Application", "name": "shop"}}),
		recordObject("r2", map[string]any{"channel": "other", "subscription": "sub", "source": map[string]any{"kind": "Application", "name": "shop"}}),
	)
	reader, _ := NewDynamicReader(client, nil)
	records, err := reader.Records(context.Background(), notification.RecordQuery{
		Channel: "hooks", Subscription: "sub", Source: notification.ObjectRef{Kind: "Application", Name: "shop"},
	})
	if err != nil {
		t.Fatalf("Records = %v", err)
	}
	if len(records) != 1 || records[0].Name != "r1" {
		t.Fatalf("records = %+v, want only r1", records)
	}
}

// TestCreateRecord__writes_one_attempt verifies the round writes one record
// natively (NOTIFY-C-3).
func TestCreateRecord__writes_one_attempt(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{DeliveryRecordResource: "DeliveryRecordList"})
	reader, _ := NewDynamicReader(client, nil)
	record := notification.Record{
		Name: "attempt-1",
		Spec: notification.RecordSpec{Channel: "hooks", Subscription: "sub",
			Source: notification.ObjectRef{Kind: "Application", Name: "shop"}, Attempt: 1},
	}
	if err := reader.CreateRecord(context.Background(), record); err != nil {
		t.Fatalf("CreateRecord = %v", err)
	}
	got, err := reader.Records(context.Background(), notification.RecordQuery{Channel: "hooks", Subscription: "sub", Source: record.Spec.Source})
	if err != nil || len(got) != 1 || got[0].Name != "attempt-1" {
		t.Fatalf("stored = %+v err %v, want the one attempt", got, err)
	}
}

// TestCreateRecord__reports_an_existing_attempt verifies a name already stored
// reads as the same attempt, not a second delivery (NOTIFY-C-3).
func TestCreateRecord__reports_an_existing_attempt(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	reader, _ := NewDynamicReader(client, nil)
	record := notification.Record{Name: "attempt-1", Spec: notification.RecordSpec{Channel: "hooks"}}
	if err := reader.CreateRecord(context.Background(), record); err != nil {
		t.Fatalf("first CreateRecord = %v", err)
	}
	err := reader.CreateRecord(context.Background(), record)
	if !errors.Is(err, notification.ErrRecordExists) {
		t.Fatalf("second CreateRecord = %v, want ErrRecordExists", err)
	}
}

// TestSourceResource__refuses_an_unknown_source verifies a source with no
// resolvable resource is an error, not an empty read (NOTIFY-C-2).
func TestSourceResource__refuses_an_unknown_source(t *testing.T) {
	reader := &DynamicReader{}
	ref := notification.ObjectRef{Kind: "Unknown", Name: "x"}
	if _, err := reader.sourceResource(ref); err == nil {
		t.Fatal("an unknown source resolved without error")
	}
}

// TestObjectStateOf__reports_an_invalid_status verifies a malformed status
// projection is an error, not a silent empty state.
func TestObjectStateOf__reports_an_invalid_status(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{"conditions": "not-a-list"},
	}}
	if _, _, err := objectStateOf(obj, notification.ObjectRef{}); err == nil {
		t.Fatal("a malformed status decoded without error")
	}
}

// TestEventOf__skips_an_event_without_an_object verifies an event without an
// involved object is skipped, not invented (KOSD-C-64).
func TestEventOf__skips_an_event_without_an_object(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"reason": "Failed",
	}}
	if _, ok, err := eventOf(obj); err != nil || ok {
		t.Fatalf("eventOf = ok %v err %v, want skipped", ok, err)
	}
}

// TestEventOf__skips_an_event_without_a_time verifies an undated event is not a
// trigger (NOTIFY-C-2).
func TestEventOf__skips_an_event_without_a_time(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"involvedObject": map[string]any{"kind": "Application", "name": "shop"},
	}}
	if _, ok, err := eventOf(obj); err != nil || ok {
		t.Fatalf("eventOf = ok %v err %v, want skipped", ok, err)
	}
}

// TestCredentialError__renders_each_shape verifies the stable code surfaces
// with or without a cause or status.
func TestCredentialError__renders_each_shape(t *testing.T) {
	if got := (&CredentialError{Code: "X"}).Error(); got != "X" {
		t.Fatalf("Error = %q, want X", got)
	}
	if got := (&CredentialError{Code: "X", cause: errors.New("boom")}).Error(); got != "X: boom" {
		t.Fatalf("Error = %q, want X: boom", got)
	}
	if got := (&CredentialError{Code: "X", StatusCode: 403}).Error(); got != "X (HTTP 403)" {
		t.Fatalf("Error = %q, want X (HTTP 403)", got)
	}
	if got := (&CredentialError{Code: "X", cause: errors.New("boom")}).Unwrap(); got == nil || got.Error() != "boom" {
		t.Fatalf("Unwrap = %v, want boom", got)
	}
}

// TestAttemptError__renders_each_shape verifies the attempt code carries its
// cause without rendering the credential.
func TestAttemptError__renders_each_shape(t *testing.T) {
	if got := (&AttemptError{Code: "Y"}).Error(); got != "Y" {
		t.Fatalf("Error = %q, want Y", got)
	}
	if got := (&AttemptError{Code: "Y", cause: errors.New("net")}).Error(); got != "Y: net" {
		t.Fatalf("Error = %q, want Y: net", got)
	}
	if got := (&AttemptError{Code: "Y"}).Reason(); got != "Y" {
		t.Fatalf("Reason = %q, want Y", got)
	}
}

// TestBearerToken__accepts_each_credential_shape verifies the webhook token
// reads from a bare string or a token/secret/value object.
func TestBearerToken__accepts_each_credential_shape(t *testing.T) {
	for name, in := range map[string]string{
		"bare string": `"abc"`,
		"token":       `{"token":"abc"}`,
		"secret":      `{"secret":"abc"}`,
		"value":       `{"value":"abc"}`,
	} {
		got, err := bearerToken([]byte(in))
		if err != nil || got != "abc" {
			t.Fatalf("%s: token = %q err %v, want abc", name, got, err)
		}
	}
	for name, in := range map[string]string{
		"empty":      ``,
		"object gap": `{}`,
		"list":       `[1]`,
		"number":     `123`,
	} {
		if _, err := bearerToken([]byte(in)); err == nil {
			t.Fatalf("%s: accepted an invalid credential", name)
		}
	}
}

// TestChannelCredentials__refuses_a_by_name_secret_lookup verifies the
// credential source refuses a by-name request: it needs the channel identity
// (NOTIFY-C-10).
func TestChannelCredentials__refuses_a_by_name_secret_lookup(t *testing.T) {
	creds := &ChannelCredentials{}
	if _, ok, err := creds.Secret(context.Background(), "hooks"); err == nil || ok {
		t.Fatalf("Secret = ok %v err %v, want a refusal", ok, err)
	}
}

// TestWebhookSender__SendGrant_refuses_a_missing_destination verifies an empty
// grant destination is a target mismatch, not a send.
func TestWebhookSender__SendGrant_refuses_a_missing_destination(t *testing.T) {
	sender := WebhookSender{}
	err := sender.SendGrant(context.Background(), notification.Channel{},
		notification.CredentialGrant{}, notification.Message{})
	if err == nil {
		t.Fatal("an empty destination was sent")
	}
	var attempt *AttemptError
	if !errors.As(err, &attempt) || attempt.Code != CodeCredentialTargetMismatch {
		t.Fatalf("SendGrant = %v, want target mismatch", err)
	}
}

// TestWebhookSender__SendGrant_refuses_an_expired_grant verifies an expired
// grant is refused before the send (NOTIFY-C-12).
func TestWebhookSender__SendGrant_refuses_an_expired_grant(t *testing.T) {
	now, _ := time.Parse(time.RFC3339, "2026-11-13T10:00:00Z")
	sender := WebhookSender{Now: func() time.Time { return now }}
	err := sender.SendGrant(context.Background(), notification.Channel{Endpoint: "https://h"},
		notification.CredentialGrant{Destination: "https://h", ExpiresAt: now.Add(-1)}, notification.Message{})
	if err == nil {
		t.Fatal("an expired grant was sent")
	}
	var attempt *AttemptError
	if !errors.As(err, &attempt) || attempt.Code != CodeCredentialAttemptExpired {
		t.Fatalf("SendGrant = %v, want attempt expired", err)
	}
}

// TestServer__Ready_reports_the_configured_state verifies readiness turns on
// only once configured and not stopping (KOSD-C-109).
func TestServer__Ready_reports_the_configured_state(t *testing.T) {
	server := newBareServer(&roundRecorder{})
	if server.Ready() {
		t.Fatal("an unconfigured server reported ready")
	}
	server.ready.Store(true)
	if !server.Ready() {
		t.Fatal("a configured server did not report ready")
	}
	server.stopping.Store(true)
	if server.Ready() {
		t.Fatal("a stopping server reported ready")
	}
}

// TestNewCredentialUseClient__rejects_an_invalid_url verifies the control plane
// URL must be an https URL (KOSD-C-113).
func TestNewCredentialUseClient__rejects_an_invalid_url(t *testing.T) {
	for _, url := range []string{"http://x", "ftp://x", "https://", " not-a-url "} {
		if _, err := NewCredentialUseClient(url, &tls.Config{}); err == nil {
			t.Fatalf("NewCredentialUseClient(%q) accepted an invalid URL", url)
		}
	}
	if _, err := NewCredentialUseClient("https://ctl", nil); err == nil {
		t.Fatal("NewCredentialUseClient accepted a nil TLS config")
	}
}

// TestInScope__admits_the_product_classes_and_the_event_stream verifies the
// reconcile endpoint's resource boundary (KOSD-C-109).
func TestInScope__admits_the_product_classes_and_the_event_stream(t *testing.T) {
	if !inScope(notification.APIGroup, notification.ResourceChannel) {
		t.Fatal("the channel class is out of scope")
	}
	if !inScope("", "events") {
		t.Fatal("the event stream is out of scope")
	}
	if inScope("other", "things") {
		t.Fatal("an unrelated resource is in scope")
	}
}

// TestAttemptError__Unwrap_exposes_the_send_failure verifies the cause is
// reachable without rendering the credential (NOTIFY-C-12).
func TestAttemptError__Unwrap_exposes_the_send_failure(t *testing.T) {
	cause := errors.New("net")
	if got := (&AttemptError{Code: "Y", cause: cause}).Unwrap(); got != cause {
		t.Fatalf("Unwrap = %v, want the cause", got)
	}
}

// TestWebhookSender__Send_posts_the_message_with_the_channel_secret verifies
// the adapter posts the message to the configured endpoint with the channel's
// secret and accepts a 2xx answer (NOTIFY-C-11).
func TestWebhookSender__Send_posts_the_message_with_the_channel_secret(t *testing.T) {
	var (
		gotURL     string
		gotMethod  string
		gotAuth    string
		gotType    string
		gotMessage notification.Message
	)
	sender := WebhookSender{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		gotURL = request.URL.String()
		gotMethod = request.Method
		gotAuth = request.Header.Get("Authorization")
		gotType = request.Header.Get("Content-Type")
		if err := json.NewDecoder(request.Body).Decode(&gotMessage); err != nil {
			t.Errorf("decode the posted message: %v", err)
		}
		return &http.Response{
			StatusCode: http.StatusAccepted,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     http.Header{},
		}, nil
	})}
	at := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	message := notification.Message{
		Subscription: "apps",
		Channel:      "hooks",
		Source:       notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
		Kind:         notification.TriggerKindEvent,
		Reason:       "Failed",
		At:           at,
	}
	if err := sender.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", message); err != nil {
		t.Fatalf("Send = %v", err)
	}
	if gotURL != "https://hooks.example.test/kos" {
		t.Errorf("the request went to %q, want the channel's endpoint", gotURL)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("the request method is %q, want POST", gotMethod)
	}
	if gotAuth != "Bearer secret-1" {
		t.Errorf("the Authorization header is %q, want the channel's secret", gotAuth)
	}
	if gotType != "application/json" {
		t.Errorf("the Content-Type is %q, want application/json", gotType)
	}
	if gotMessage.Subscription != "apps" || gotMessage.Channel != "hooks" ||
		gotMessage.Reason != "Failed" || !gotMessage.At.Equal(at) {
		t.Errorf("the posted message reads %+v, want the trigger's identity", gotMessage)
	}
	if gotMessage.Source != message.Source || gotMessage.Kind != message.Kind {
		t.Errorf("the posted message reads source %+v kind %q, want %+v/%q",
			gotMessage.Source, gotMessage.Kind, message.Source, message.Kind)
	}
}

// TestWebhookSender__Send_rejects_a_non_2xx_answer verifies a refused answer is
// a delivery failure, not a silent success (NOTIFY-C-4).
func TestWebhookSender__Send_rejects_a_non_2xx_answer(t *testing.T) {
	sender := WebhookSender{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadGateway,
			Status:     "502 Bad Gateway",
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     http.Header{},
		}, nil
	})}
	err := sender.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{})
	if err == nil {
		t.Fatal("Send accepted a 502 answer")
	}
	if !strings.Contains(err.Error(), "502") {
		t.Errorf("Send = %v, want the channel's answer in the failure", err)
	}
}

// TestControlPlaneTLSConfig__rejects_missing_material verifies the client
// identity and CA are combined — an empty file is an error, so a server that
// cannot authenticate the control plane never starts (KOSD-C-113).
func TestControlPlaneTLSConfig__rejects_missing_material(t *testing.T) {
	if _, err := ControlPlaneTLSConfig("", "", ""); err == nil {
		t.Fatal("ControlPlaneTLSConfig accepted no material")
	}
}

// TestRun__reports_an_address_it_cannot_listen_on verifies a bind failure is
// returned instead of a serving endpoint (KOSD-C-111). The listening and TLS
// cycle itself lives in the integration suite.
func TestRun__reports_an_address_it_cannot_listen_on(t *testing.T) {
	server := newBareServer(&roundRecorder{})
	server.address = "127.0.0.1:-1"
	if err := server.Run(context.Background()); err == nil {
		t.Fatal("Run accepted an unusable listen address")
	}
}
