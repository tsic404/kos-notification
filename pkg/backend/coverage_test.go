package backend

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// subscriptionObject builds one stored subscription unstructured object.
func subscriptionObject(name string, source notification.ObjectRef, channels []string) *unstructured.Unstructured {
	channelList := make([]any, 0, len(channels))
	for _, channel := range channels {
		channelList = append(channelList, channel)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindSubscription,
		"metadata":   map[string]any{"name": name, "creationTimestamp": "2026-12-07T09:00:00Z"},
		"spec": map[string]any{
			"source":   map[string]any{"kind": source.Kind, "namespace": source.Namespace, "name": source.Name},
			"channels": channelList,
		},
	}}
}

// channelObject builds one stored channel unstructured object.
func channelObject(name, endpoint string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata":   map[string]any{"name": name, "uid": "channel-uid", "resourceVersion": "17"},
		"spec":       map[string]any{"kind": notification.ChannelKindWebhook, "endpoint": endpoint},
	}}
}

// recordObject builds one stored delivery record unstructured object.
func recordObject(name string, channel, subscription string, source notification.ObjectRef, attempt int) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindDeliveryRecord,
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"channel":      channel,
			"subscription": subscription,
			"source":       map[string]any{"kind": source.Kind, "namespace": source.Namespace, "name": source.Name},
			"attempt":      float64(attempt),
			"result":       notification.ResultFailed,
			"reason":       "test",
		},
	}}
}

// TestSubscriptions__lists_and_sorts verifies the DynamicReader lists
// subscriptions and sorts them by name (NOTIFY-C-2).
func TestSubscriptions__lists_and_sorts(t *testing.T) {
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{SubscriptionResource: "SubscriptionList"},
		subscriptionObject("apps", source, []string{"hooks"}),
		subscriptionObject("team", source, []string{"hooks"}),
	)
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	states, err := reader.Subscriptions(context.Background())
	if err != nil {
		t.Fatalf("list subscriptions: %v", err)
	}
	if len(states) != 2 {
		t.Fatalf("subscriptions = %+v, want 2", states)
	}
	if states[0].Name != "apps" || states[1].Name != "team" {
		t.Errorf("subscriptions are not sorted by name: %+v", states)
	}
	if states[0].Spec.Channels[0] != "hooks" {
		t.Errorf("subscription channels read as %v", states[0].Spec.Channels)
	}
}

// TestSubscriptions__propagates_list_errors verifies a list failure is wrapped.
func TestSubscriptions__propagates_list_errors(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{SubscriptionResource: "SubscriptionList"},
	)
	client.PrependReactor("list", "subscriptions", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API is down")
	})
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	if _, err := reader.Subscriptions(context.Background()); err == nil || !strings.Contains(err.Error(), "list subscriptions") {
		t.Fatalf("a list failure was not wrapped: %v", err)
	}
}

// TestChannel__reads_and_reports_not_found verifies the DynamicReader reads a
// channel with its native identity and reports a missing channel as not found
// (NOTIFY-C-10).
func TestChannel__reads_and_reports_not_found(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), channelObject("hooks", "https://hooks.example.test/kos"))
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	channel, found, err := reader.Channel(context.Background(), "hooks")
	if err != nil {
		t.Fatalf("read the channel: %v", err)
	}
	if !found {
		t.Fatalf("the channel was reported as not found")
	}
	if channel.Name != "hooks" || channel.UID != "channel-uid" || channel.ConfigVersion != "17" {
		t.Errorf("the channel identity reads %+v", channel)
	}

	_, found, err = reader.Channel(context.Background(), "missing")
	if err != nil {
		t.Fatalf("a missing channel returned an error: %v", err)
	}
	if found {
		t.Fatalf("a missing channel was reported as found")
	}
}

// TestChannel__propagates_read_errors verifies a non-NotFound read failure is
// wrapped.
func TestChannel__propagates_read_errors(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	client.PrependReactor("get", "channels", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API is down")
	})
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	if _, _, err := reader.Channel(context.Background(), "hooks"); err == nil || !strings.Contains(err.Error(), "read channel") {
		t.Fatalf("a read failure was not wrapped: %v", err)
	}
}

// TestObjectState__reads_conditions_and_reports_not_found verifies the
// DynamicReader reads a source object's status conditions and reports a
// deleted object as not found (NOTIFY-C-2).
func TestObjectState__reads_conditions_and_reports_not_found(t *testing.T) {
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": applicationGroup + "/v1beta1",
		"kind":       notification.KindApplication,
		"metadata":   map[string]any{"name": "shop", "namespace": "apps"},
		"status": map[string]any{
			"conditions": []any{
				map[string]any{"type": "Ready", "status": "True", "reason": "Succeeded", "lastTransitionTime": "2026-12-07T09:00:00Z"},
			},
		},
	}}
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), object)
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	state, found, err := reader.ObjectState(context.Background(), source)
	if err != nil {
		t.Fatalf("read the object state: %v", err)
	}
	if !found {
		t.Fatalf("the object state was reported as not found")
	}
	if len(state.Conditions) != 1 || state.Conditions[0].Type != "Ready" {
		t.Errorf("the conditions read as %+v", state.Conditions)
	}

	missing := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "gone"}
	_, found, err = reader.ObjectState(context.Background(), missing)
	if err != nil {
		t.Fatalf("a missing object returned an error: %v", err)
	}
	if found {
		t.Fatalf("a missing object was reported as found")
	}
}

// TestObjectState__propagates_read_errors verifies a non-NotFound read failure
// is wrapped.
func TestObjectState__propagates_read_errors(t *testing.T) {
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	client.PrependReactor("get", "applications", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API is down")
	})
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	if _, _, err := reader.ObjectState(context.Background(), source); err == nil || !strings.Contains(err.Error(), "read the state") {
		t.Fatalf("a read failure was not wrapped: %v", err)
	}
}

// TestRecords__filters_and_sorts verifies the DynamicReader lists delivery
// records and filters them by the query target (NOTIFY-C-3).
func TestRecords__filters_and_sorts(t *testing.T) {
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{DeliveryRecordResource: "DeliveryRecordList"},
		recordObject("delivery-a-1", "hooks", "apps", source, 1),
		recordObject("delivery-b-1", "audit", "apps", source, 1),
		recordObject("delivery-a-2", "hooks", "apps", source, 2),
	)
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	records, err := reader.Records(context.Background(), notification.RecordQuery{
		Channel: "hooks", Subscription: "apps", Source: source,
	})
	if err != nil {
		t.Fatalf("list records: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %+v, want the two hooks records", records)
	}
	if records[0].Name != "delivery-a-1" || records[1].Name != "delivery-a-2" {
		t.Errorf("records are not sorted by name: %+v", records)
	}
}

// TestRecords__propagates_list_errors verifies a list failure is wrapped.
func TestRecords__propagates_list_errors(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{DeliveryRecordResource: "DeliveryRecordList"},
	)
	client.PrependReactor("list", "deliveryrecords", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API is down")
	})
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	if _, err := reader.Records(context.Background(), notification.RecordQuery{}); err == nil || !strings.Contains(err.Error(), "list delivery records") {
		t.Fatalf("a list failure was not wrapped: %v", err)
	}
}

// TestCreateRecord__writes_natively_and_refuses_duplicates verifies the
// DynamicReader writes one attempt's record natively and maps an already-exists
// error to the product's ErrRecordExists (NOTIFY-C-3).
func TestCreateRecord__writes_natively_and_refuses_duplicates(t *testing.T) {
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	record := notification.Record{
		Name: "delivery-abc-1",
		Spec: notification.RecordSpec{
			Channel: "hooks", Subscription: "apps", Source: source,
			Attempt: 1, Result: notification.ResultDelivered,
		},
	}
	if err := reader.CreateRecord(context.Background(), record); err != nil {
		t.Fatalf("create the record: %v", err)
	}
	if err := reader.CreateRecord(context.Background(), record); !errors.Is(err, notification.ErrRecordExists) {
		t.Fatalf("a duplicate record returned %v, want ErrRecordExists", err)
	}
}

// TestCreateRecord__propagates_create_errors verifies a non-AlreadyExists
// create failure is wrapped.
func TestCreateRecord__propagates_create_errors(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	client.PrependReactor("create", "deliveryrecords", func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API is down")
	})
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	record := notification.Record{
		Name: "delivery-abc-1",
		Spec: notification.RecordSpec{
			Channel: "hooks", Subscription: "apps",
			Source: notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
			Attempt: 1, Result: notification.ResultDelivered,
		},
	}
	if err := reader.CreateRecord(context.Background(), record); err == nil || !strings.Contains(err.Error(), "create delivery record") {
		t.Fatalf("a create failure was not wrapped: %v", err)
	}
}

// TestObjectStateOf__decodes_status_conditions verifies the object state
// projection decodes the status conditions and skips undated ones
// (NOTIFY-C-2).
func TestObjectStateOf__decodes_status_conditions(t *testing.T) {
	ref := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	object := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{
			"conditions": []any{
				map[string]any{"type": "Ready", "status": "True", "reason": "Succeeded", "lastTransitionTime": "2026-12-07T09:00:00Z"},
				map[string]any{"type": "Reconciled", "status": "False", "reason": "VolumeLost", "lastTransitionTime": "2026-12-07T08:00:00Z"},
				map[string]any{"type": "Undated", "status": "True", "reason": "NoTime"},
			},
		},
	}}
	state, found, err := objectStateOf(object, ref)
	if err != nil {
		t.Fatalf("project the state: %v", err)
	}
	if !found {
		t.Fatalf("the state was reported as not found")
	}
	if len(state.Conditions) != 3 {
		t.Fatalf("conditions = %+v, want all three", state.Conditions)
	}
	if state.Conditions[0].Type != "Ready" || state.Conditions[1].Type != "Reconciled" ||
		state.Conditions[2].Type != "Undated" || !state.Conditions[2].LastTransitionTime.IsZero() {
		t.Errorf("conditions read as %+v", state.Conditions)
	}
}

// TestObjectStateOf__handles_missing_status verifies an object without a
// status block projects an empty condition list.
func TestObjectStateOf__handles_missing_status(t *testing.T) {
	ref := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	object := &unstructured.Unstructured{Object: map[string]any{}}
	state, found, err := objectStateOf(object, ref)
	if err != nil {
		t.Fatalf("project the state: %v", err)
	}
	if !found {
		t.Fatalf("the state was reported as not found")
	}
	if len(state.Conditions) != 0 {
		t.Errorf("conditions = %+v, want empty", state.Conditions)
	}
}

// TestSpecMap__renders_spec_as_object verifies the spec rendering round-trips
// through JSON.
func TestSpecMap__renders_spec_as_object(t *testing.T) {
	spec := notification.RecordSpec{
		Channel: "hooks", Subscription: "apps",
		Source: notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
		Attempt: 1, Result: notification.ResultDelivered,
	}
	rendered, err := specMap(spec)
	if err != nil {
		t.Fatalf("render the spec: %v", err)
	}
	if rendered["channel"] != "hooks" || rendered["attempt"] != float64(1) {
		t.Errorf("the rendered spec reads %+v", rendered)
	}
}

// TestParseTime__reads_rfc3339_and_zero verifies the timestamp parser handles
// valid, empty and malformed values.
func TestParseTime__reads_rfc3339_and_zero(t *testing.T) {
	if got, err := parseTime("2026-12-07T09:00:00Z"); err != nil || got.IsZero() {
		t.Errorf("a valid timestamp did not parse: %v %v", got, err)
	}
	if got, err := parseTime(""); err != nil || !got.IsZero() {
		t.Errorf("an empty timestamp did not read as zero: %v %v", got, err)
	}
	if _, err := parseTime("not-a-time"); err == nil {
		t.Errorf("a malformed timestamp did not fail")
	}
}

// TestNewDynamicReader__requires_client verifies the adapter refuses a nil
// client.
func TestNewDynamicReader__requires_client(t *testing.T) {
	if _, err := NewDynamicReader(nil, nil); err == nil {
		t.Fatalf("a nil client was accepted")
	}
}

// TestChannelCredentials__secret_reports_unavailable verifies the credential
// source reports it cannot answer by name (NOTIFY-C-10).
func TestChannelCredentials__secret_reports_unavailable(t *testing.T) {
	credentials, err := NewChannelCredentials(&CredentialUseClient{})
	if err != nil {
		t.Fatalf("build the credential source: %v", err)
	}
	_, _, err = credentials.Secret(context.Background(), "hooks")
	if err == nil {
		t.Fatalf("the credential source answered Secret by name")
	}
	var coded *CredentialError
	if !errors.As(err, &coded) || coded.Code != CodeCredentialRequestInvalid {
		t.Fatalf("the Secret refusal reads %v, want %q", err, CodeCredentialRequestInvalid)
	}
}

// TestChannelCredentials__grant_requires_identity verifies the credential
// source refuses a channel without its native identity (NOTIFY-C-10).
func TestChannelCredentials__grant_requires_identity(t *testing.T) {
	credentials, err := NewChannelCredentials(&CredentialUseClient{})
	if err != nil {
		t.Fatalf("build the credential source: %v", err)
	}
	_, _, err = credentials.Grant(context.Background(), notification.Channel{Name: "hooks"})
	if err == nil {
		t.Fatalf("a channel without identity was granted a credential")
	}
	var coded *CredentialError
	if !errors.As(err, &coded) || coded.Code != CodeCredentialRequestInvalid {
		t.Fatalf("the identity refusal reads %v, want %q", err, CodeCredentialRequestInvalid)
	}
}

// TestChannelCredentials__grant_maps_attempt_id_failure verifies a failed
// attempt-id generation maps to the unavailable code.
func TestChannelCredentials__grant_maps_attempt_id_failure(t *testing.T) {
	credentials := &ChannelCredentials{
		Client:       &CredentialUseClient{},
		newAttemptID: func() (string, error) { return "", errors.New("no randomness") },
	}
	_, _, err := credentials.Grant(context.Background(), notification.Channel{
		Name: "hooks", UID: "uid", ConfigVersion: "17", Endpoint: "https://hooks.example.test/kos",
	})
	if err == nil {
		t.Fatalf("a failed attempt-id generation was not reported")
	}
	var coded *CredentialError
	if !errors.As(err, &coded) || coded.Code != CodeCredentialUseUnavailable {
		t.Fatalf("the attempt-id failure reads %v, want %q", err, CodeCredentialUseUnavailable)
	}
}

// TestWebhookSender__send_posts_the_message verifies the plain Send posts the
// message to the channel endpoint.
func TestWebhookSender__send_posts_the_message(t *testing.T) {
	received := make(chan notification.Message, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		message := notification.Message{}
		if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
			t.Errorf("decode the message: %v", err)
		}
		received <- message
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	sender := WebhookSender{}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: server.URL}
	message := notification.Message{Subscription: "apps", Channel: "hooks", Reason: "Failed"}
	if err := sender.Send(context.Background(), channel, "secret", message); err != nil {
		t.Fatalf("send the message: %v", err)
	}
	got := <-received
	if got.Subscription != "apps" || got.Channel != "hooks" || got.Reason != "Failed" {
		t.Errorf("the channel received %+v", got)
	}
}

// TestWebhookSender__send_maps_failure verifies a non-2xx answer is a failure.
func TestWebhookSender__send_maps_failure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()

	sender := WebhookSender{}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: server.URL}
	err := sender.Send(context.Background(), channel, "secret", notification.Message{})
	if err == nil {
		t.Fatalf("a 502 answer was accepted")
	}
	if !strings.Contains(err.Error(), "502") {
		t.Errorf("the failure does not name the status: %v", err)
	}
}

// TestWebhookSender__send_maps_transport_failure verifies an unreachable
// destination is a transport failure.
func TestWebhookSender__send_maps_transport_failure(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	unreachable := closed.URL
	closed.Close()

	sender := WebhookSender{}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: unreachable}
	err := sender.Send(context.Background(), channel, "secret", notification.Message{})
	if err == nil {
		t.Fatalf("an unreachable destination was accepted")
	}
}

// TestWebhookSender__send_grant_requires_destination verifies a grant without
// a destination is refused (NOTIFY-C-11).
func TestWebhookSender__send_grant_requires_destination(t *testing.T) {
	sender := WebhookSender{}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos"}
	err := sender.SendGrant(context.Background(), channel, notification.CredentialGrant{Secret: "s"}, notification.Message{})
	var attempt *AttemptError
	if !errors.As(err, &attempt) || attempt.Code != CodeCredentialTargetMismatch {
		t.Fatalf("a grant without destination reads %v, want %q", err, CodeCredentialTargetMismatch)
	}
}

// TestWebhookSender__send_grant_refuses_expired verifies a grant that expired
// before the send is never used (NOTIFY-C-11).
func TestWebhookSender__send_grant_refuses_expired(t *testing.T) {
	sender := WebhookSender{Now: func() time.Time { return time.Now() }}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos"}
	err := sender.SendGrant(context.Background(), channel, notification.CredentialGrant{
		Secret: "s", Destination: "https://hooks.example.test/kos", ExpiresAt: time.Now().Add(-time.Second),
	}, notification.Message{})
	var attempt *AttemptError
	if !errors.As(err, &attempt) || attempt.Code != CodeCredentialAttemptExpired {
		t.Fatalf("an expired grant reads %v, want %q", err, CodeCredentialAttemptExpired)
	}
}

// TestWebhookSender__send_grant_maps_transport_failure verifies a transport
// failure during a grant send maps to credential_transport_failed.
func TestWebhookSender__send_grant_maps_transport_failure(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	unreachable := closed.URL
	closed.Close()

	sender := WebhookSender{}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: unreachable}
	err := sender.SendGrant(context.Background(), channel, notification.CredentialGrant{
		Secret: "s", Destination: unreachable,
	}, notification.Message{})
	var attempt *AttemptError
	if !errors.As(err, &attempt) || attempt.Code != CodeCredentialTransportFailed {
		t.Fatalf("a transport failure reads %v, want %q", err, CodeCredentialTransportFailed)
	}
}

// TestWebhookSender__send_grant_maps_response_code verifies a destination
// response becomes the attempt's reason code (NOTIFY-C-12).
func TestWebhookSender__send_grant_maps_response_code(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()

	sender := WebhookSender{}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: server.URL}
	err := sender.SendGrant(context.Background(), channel, notification.CredentialGrant{
		Secret: "s", Destination: server.URL,
	}, notification.Message{})
	var attempt *AttemptError
	if !errors.As(err, &attempt) || attempt.Code != "502" {
		t.Fatalf("a 502 answer reads %v, want the code 502", err)
	}
}

// TestWebhookSender__send_grant_delivers_successfully verifies a grant that
// reaches a 2xx destination succeeds.
func TestWebhookSender__send_grant_delivers_successfully(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	sender := WebhookSender{}
	channel := notification.Channel{Name: "hooks", Kind: notification.ChannelKindWebhook, Endpoint: "https://elsewhere.example.test"}
	err := sender.SendGrant(context.Background(), channel, notification.CredentialGrant{
		Secret: "s", Destination: server.URL,
	}, notification.Message{})
	if err != nil {
		t.Fatalf("a grant to a 2xx destination failed: %v", err)
	}
}

// TestWebhookSender__now_defaults_to_time_now verifies the clock default.
func TestWebhookSender__now_defaults_to_time_now(t *testing.T) {
	sender := WebhookSender{}
	if got := sender.now(); got.IsZero() {
		t.Errorf("the default clock reads zero")
	}
	fixed := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	sender = WebhookSender{Now: func() time.Time { return fixed }}
	if got := sender.now(); !got.Equal(fixed) {
		t.Errorf("the configured clock reads %v, want %v", got, fixed)
	}
}

// TestAttemptError__renders_code_and_unwrap verifies the AttemptError renders
// its code and exposes the cause.
func TestAttemptError__renders_code_and_unwrap(t *testing.T) {
	cause := errors.New("the transport failed")
	err := &AttemptError{Code: "502", cause: cause}
	if got := err.Error(); !strings.Contains(got, "502") || !strings.Contains(got, "the transport failed") {
		t.Errorf("the error renders %q", got)
	}
	if !errors.Is(err, cause) {
		t.Errorf("the cause is not unwrapped")
	}
	if err.Reason() != "502" {
		t.Errorf("the reason reads %q, want 502", err.Reason())
	}

	bare := &AttemptError{Code: "307"}
	if got := bare.Error(); got != "307" {
		t.Errorf("a bare error renders %q, want 307", got)
	}
}

// TestBearerToken__reads_credential_shapes verifies the credential token
// reader handles the documented shapes (NOTIFY-C-10).
func TestBearerToken__reads_credential_shapes(t *testing.T) {
	if token, err := bearerToken(json.RawMessage(`"attempt-secret-1"`)); err != nil || token != "attempt-secret-1" {
		t.Errorf("a string credential reads %q/%v", token, err)
	}
	if token, err := bearerToken(json.RawMessage(`{"token":"attempt-secret-1"}`)); err != nil || token != "attempt-secret-1" {
		t.Errorf("a token object reads %q/%v", token, err)
	}
	if token, err := bearerToken(json.RawMessage(`{"secret":"attempt-secret-1"}`)); err != nil || token != "attempt-secret-1" {
		t.Errorf("a secret object reads %q/%v", token, err)
	}
	if token, err := bearerToken(json.RawMessage(`{"value":"attempt-secret-1"}`)); err != nil || token != "attempt-secret-1" {
		t.Errorf("a value object reads %q/%v", token, err)
	}
	for _, credential := range []json.RawMessage{
		json.RawMessage(``),
		json.RawMessage(`""`),
		json.RawMessage(`123`),
		json.RawMessage(`{"other":"value"}`),
		json.RawMessage(`{"token":""}`),
		json.RawMessage(`not-json`),
	} {
		if _, err := bearerToken(credential); err == nil {
			t.Errorf("the credential %s was accepted", credential)
		}
	}
}

// TestCredentialShapeError__reports_invalid verifies the shape error carries
// the invalid-request code.
func TestCredentialShapeError__reports_invalid(t *testing.T) {
	err := credentialShapeError()
	var coded *CredentialError
	if !errors.As(err, &coded) || coded.Code != CodeCredentialRequestInvalid {
		t.Fatalf("the shape error reads %v, want %q", err, CodeCredentialRequestInvalid)
	}
}

// TestCredentialError__renders_code_and_status verifies the CredentialError
// renders its code, HTTP status and cause.
func TestCredentialError__renders_code_and_status(t *testing.T) {
	cause := errors.New("the transport failed")
	err := &CredentialError{Code: CodeCredentialTransportFailed, StatusCode: 0, cause: cause}
	if got := err.Error(); !strings.Contains(got, CodeCredentialTransportFailed) {
		t.Errorf("the error renders %q", got)
	}
	err = &CredentialError{Code: CodeCredentialUseForbidden, StatusCode: 403}
	if got := err.Error(); !strings.Contains(got, "403") {
		t.Errorf("the status renders %q", got)
	}
	err = &CredentialError{Code: CodeCredentialUseUnavailable}
	if got := err.Error(); got != CodeCredentialUseUnavailable {
		t.Errorf("a bare error renders %q", got)
	}
	if err.Reason() != CodeCredentialUseUnavailable {
		t.Errorf("the reason reads %q", err.Reason())
	}
}

// TestCredentialError__unwrap_exposes_cause verifies the cause is unwrapped.
func TestCredentialError__unwrap_exposes_cause(t *testing.T) {
	cause := errors.New("the transport failed")
	err := &CredentialError{Code: CodeCredentialTransportFailed, cause: cause}
	if !errors.Is(err, cause) {
		t.Errorf("the cause is not unwrapped")
	}
}

// TestNewCredentialUseClient__requires_https_and_tls verifies the credential
// client refuses a non-https URL and a missing TLS configuration.
func TestNewCredentialUseClient__requires_https_and_tls(t *testing.T) {
	tlsConfig := &tls.Config{}
	if _, err := NewCredentialUseClient("http://control.example.test", tlsConfig); err == nil {
		t.Errorf("a non-https URL was accepted")
	}
	if _, err := NewCredentialUseClient("https://control.example.test", nil); err == nil {
		t.Errorf("a missing TLS configuration was accepted")
	}
	client, err := NewCredentialUseClient("https://control.example.test/", tlsConfig)
	if err != nil {
		t.Fatalf("build the client: %v", err)
	}
	if client.baseURL != "https://control.example.test" {
		t.Errorf("the base URL reads %q, want the trailing slash trimmed", client.baseURL)
	}
}

// TestControlPlaneTLSConfig__loads_identity_and_ca verifies the control-plane
// client TLS configuration loads the identity and the CA (KOSD-C-113).
func TestControlPlaneTLSConfig__loads_identity_and_ca(t *testing.T) {
	authority := newTestAuthority(t)
	files := authority.files(t, "notification-backend", nil)
	config, err := ControlPlaneTLSConfig(files.certFile, files.keyFile, files.caFile)
	if err != nil {
		t.Fatalf("build the control-plane TLS config: %v", err)
	}
	if config.MinVersion != tls.VersionTLS12 {
		t.Errorf("the minimum version is %d, want TLS 1.2", config.MinVersion)
	}
	if len(config.Certificates) != 1 {
		t.Errorf("the client identity is not loaded")
	}
	if config.RootCAs == nil {
		t.Errorf("the CA pool is not loaded")
	}
}

// TestControlPlaneTLSConfig__requires_identity verifies missing identity files
// are refused.
func TestControlPlaneTLSConfig__requires_identity(t *testing.T) {
	if _, err := ControlPlaneTLSConfig("", "", ""); err == nil {
		t.Errorf("missing identity files were accepted")
	}
}

// TestServerTLSConfig__requires_identity verifies missing identity files are
// refused.
func TestServerTLSConfig__requires_identity(t *testing.T) {
	if _, err := ServerTLSConfig("", "", ""); err == nil {
		t.Errorf("missing identity files were accepted")
	}
}

// TestCaPool__requires_valid_pem verifies the CA pool refuses a missing or
// invalid bundle.
func TestCaPool__requires_valid_pem(t *testing.T) {
	if _, err := caPool(""); err == nil {
		t.Errorf("a missing CA file was accepted")
	}
	dir := t.TempDir()
	bad := writeFile(t, dir, "bad.crt", []byte("not a certificate"))
	if _, err := caPool(bad); err == nil {
		t.Errorf("an invalid CA bundle was accepted")
	}
}

// TestNewServer__requires_rounder verifies the server refuses a missing round
// runner.
func TestNewServer__requires_rounder(t *testing.T) {
	authority := newTestAuthority(t)
	files := authority.files(t, "notification-backend", nil)
	if _, err := NewServer(ServerConfig{
		TLSCert: files.certFile, TLSKey: files.keyFile, ClientCA: files.caFile,
	}, nil, nil); err == nil {
		t.Fatalf("a missing round runner was accepted")
	}
}

// TestNewServer__uses_default_address verifies an empty address uses the
// default port.
func TestNewServer__uses_default_address(t *testing.T) {
	authority := newTestAuthority(t)
	files := authority.files(t, "notification-backend", nil)
	server, err := NewServer(ServerConfig{
		TLSCert: files.certFile, TLSKey: files.keyFile, ClientCA: files.caFile,
	}, &roundRecorder{}, nil)
	if err != nil {
		t.Fatalf("build the server: %v", err)
	}
	if server.address != DefaultAddress {
		t.Errorf("the address reads %q, want %q", server.address, DefaultAddress)
	}
}

// TestServer__ready_reports_construction_state verifies Ready reports whether
// the endpoint is constructed and not stopping.
func TestServer__ready_reports_construction_state(t *testing.T) {
	server := newBareServer(&roundRecorder{})
	if server.Ready() {
		t.Errorf("an unconstructed server reports ready")
	}
	server.ready.Store(true)
	if !server.Ready() {
		t.Errorf("a constructed server does not report ready")
	}
	server.stopping.Store(true)
	if server.Ready() {
		t.Errorf("a stopping server reports ready")
	}
}

// TestServer__handler_is_configured verifies the handler is built from the
// routes.
func TestServer__handler_is_configured(t *testing.T) {
	server := newBareServer(&roundRecorder{})
	if server.Handler() == nil {
		t.Fatalf("the handler is not configured")
	}
}

// TestServerTLSConfig__rejects_bad_identity verifies a bad certificate pair is
// refused.
func TestServerTLSConfig__rejects_bad_identity(t *testing.T) {
	authority := newTestAuthority(t)
	dir := t.TempDir()
	badCert := writeFile(t, dir, "bad.crt", []byte("not a certificate"))
	badKey := writeFile(t, dir, "bad.key", []byte("not a key"))
	caFile := writeFile(t, dir, "ca.crt", authority.pem)
	if _, err := ServerTLSConfig(badCert, badKey, caFile); err == nil {
		t.Fatalf("a bad certificate pair was accepted")
	}
}

// TestControlPlaneTLSConfig__rejects_bad_identity verifies a bad certificate
// pair is refused.
func TestControlPlaneTLSConfig__rejects_bad_identity(t *testing.T) {
	authority := newTestAuthority(t)
	dir := t.TempDir()
	badCert := writeFile(t, dir, "bad.crt", []byte("not a certificate"))
	badKey := writeFile(t, dir, "bad.key", []byte("not a key"))
	caFile := writeFile(t, dir, "ca.crt", authority.pem)
	if _, err := ControlPlaneTLSConfig(badCert, badKey, caFile); err == nil {
		t.Fatalf("a bad certificate pair was accepted")
	}
}

// TestServer__run_serves_and_stops verifies the private endpoint serves
// readiness and stops cleanly when the context is canceled (KOSD-C-111).
func TestServer__run_serves_and_stops(t *testing.T) {
	authority := newTestAuthority(t)
	files := authority.files(t, "notification-backend", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth})
	server, err := NewServer(ServerConfig{
		TLSCert: files.certFile, TLSKey: files.keyFile, ClientCA: files.caFile,
	}, &roundRecorder{}, nil)
	if err != nil {
		t.Fatalf("build the server: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- server.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if server.Ready() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !server.Ready() {
		cancel()
		t.Fatalf("the server did not become ready")
	}

	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("the server stopped with an error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the server did not stop within 10s")
	}
}

// TestReadyz__rejects_non_get verifies the readiness endpoint refuses a
// non-GET method.
func TestReadyz__rejects_non_get(t *testing.T) {
	server := newBareServer(&roundRecorder{})
	server.ready.Store(true)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/readyz", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /readyz answered %d, want 405", response.Code)
	}
}

// TestReconcile__refuses_before_stopping_check verifies the reconcile
// endpoint refuses a trigger while stopping.
func TestReconcile__refuses_before_stopping_check(t *testing.T) {
	rounder := &roundRecorder{}
	server := newBareServer(rounder)
	server.ready.Store(true)
	server.stopping.Store(true)
	response := postReconcile(t, server, ReconcileRequest{Group: "", Resource: "events", Name: "shop.1"})
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("a stopping backend answered %d, want 503", response.Code)
	}
}

// TestReconcile__refuses_after_round_when_stopping verifies the reconcile
// endpoint refuses after a round when the backend is stopping.
func TestReconcile__refuses_after_round_when_stopping(t *testing.T) {
	rounder := &roundRecorder{}
	server := newBareServer(rounder)
	server.ready.Store(true)

	// The rounder succeeds, but marks the server stopping after the round.
	// The handler checks stopping after the round, so it must answer 503.
	stoppingRounder := &stoppingRounder{rounder: rounder, server: server}
	server.rounder = stoppingRounder
	response := postReconcile(t, server, ReconcileRequest{Group: "", Resource: "events", Name: "shop.1"})
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("a stopping backend after a round answered %d, want 503", response.Code)
	}
}

// stoppingRounder runs one round and then marks the server as stopping.
type stoppingRounder struct {
	rounder *roundRecorder
	server   *Server
}

// Sync runs the round and marks the server stopping.
func (r *stoppingRounder) Sync(ctx context.Context) (notification.Report, error) {
	report, err := r.rounder.Sync(ctx)
	r.server.stopping.Store(true)
	return report, err
}

// TestInScope__covers_the_declared_resources verifies the scope check admits
// the delivery controller's own resources and the core event group.
func TestInScope__covers_the_declared_resources(t *testing.T) {
	admitted := []struct{ group, resource string }{
		{notification.APIGroup, notification.ResourceChannel},
		{notification.APIGroup, notification.ResourceSubscription},
		{notification.APIGroup, notification.ResourceDeliveryRecord},
		{"", "events"},
	}
	for _, entry := range admitted {
		if !inScope(entry.group, entry.resource) {
			t.Errorf("%s/%s is out of scope", entry.group, entry.resource)
		}
	}
	refused := []struct{ group, resource string }{
		{"", "pods"},
		{notification.APIGroup, "configs"},
		{"example.com", notification.ResourceChannel},
	}
	for _, entry := range refused {
		if inScope(entry.group, entry.resource) {
			t.Errorf("%s/%s is in scope", entry.group, entry.resource)
		}
	}
}

// TestLoggerOf__defaults_to_discard verifies a missing logger is discarded.
func TestLoggerOf__defaults_to_discard(t *testing.T) {
	if got := loggerOf(nil); got == nil {
		t.Fatalf("a missing logger read as nil")
	}
}
