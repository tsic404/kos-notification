package backend

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// TestChannelOfCarriesNativeIdentity verifies the channel projection carries
// the uid and config version a credential request names (NOTIFY-C-10).
func TestChannelOfCarriesNativeIdentity(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name":            "hooks",
			"uid":             "channel-uid",
			"resourceVersion": "17",
		},
		"spec": map[string]any{
			"kind":     notification.ChannelKindWebhook,
			"endpoint": "https://hooks.example.test/notify",
		},
	}}
	channel, err := channelOf(object)
	if err != nil {
		t.Fatalf("project the channel: %v", err)
	}
	if channel.Name != "hooks" || channel.Kind != notification.ChannelKindWebhook ||
		channel.Endpoint != "https://hooks.example.test/notify" {
		t.Errorf("the channel projection reads %+v", channel)
	}
	if channel.UID != "channel-uid" || channel.ConfigVersion != "17" {
		t.Errorf("the channel identity reads %q/%q, want channel-uid/17", channel.UID, channel.ConfigVersion)
	}
}

// TestSubscriptionStateProjectsSpec verifies the subscription read carries its
// matching rule and establishment time (NOTIFY-C-2).
func TestSubscriptionStateProjectsSpec(t *testing.T) {
	createdAt := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindSubscription,
		"metadata": map[string]any{
			"name":              "apps",
			"creationTimestamp": createdAt.Format(time.RFC3339),
		},
		"spec": map[string]any{
			"source": map[string]any{
				"kind": notification.KindApplication, "namespace": "apps", "name": "shop",
			},
			"reasons":  []any{"Failed"},
			"channels": []any{"hooks"},
		},
	}}
	state, err := subscriptionState(object)
	if err != nil {
		t.Fatalf("project the subscription: %v", err)
	}
	if state.Name != "apps" || !state.CreatedAt.Equal(createdAt) {
		t.Errorf("the subscription reads %q established at %v", state.Name, state.CreatedAt)
	}
	if state.Spec.Source.Kind != notification.KindApplication ||
		state.Spec.Source.Name != "shop" || len(state.Spec.Channels) != 1 ||
		state.Spec.Channels[0] != "hooks" {
		t.Errorf("the subscription spec reads %+v", state.Spec)
	}
}

// TestEventOfProjectsInvolvedObject verifies the event read names the source
// object, the reason and the newest observation (KOSD-C-64).
func TestEventOfProjectsInvolvedObject(t *testing.T) {
	observed := time.Date(2026, 12, 7, 9, 59, 0, 0, time.UTC)
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Event",
		"metadata": map[string]any{
			"name":              "shop.1",
			"namespace":         "apps",
			"creationTimestamp": observed.Add(-time.Hour).Format(time.RFC3339),
		},
		"involvedObject": map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1", "kind": notification.KindApplication,
			"namespace": "apps", "name": "shop",
		},
		"reason": "Failed",
		"series": map[string]any{"lastObservedTime": observed.Format(time.RFC3339)},
	}}
	event, ok, err := eventOf(object)
	if err != nil {
		t.Fatalf("project the event: %v", err)
	}
	if !ok {
		t.Fatalf("the event was skipped")
	}
	if event.Name != "apps/shop.1" || event.Reason != "Failed" || !event.LastSeen.Equal(observed) {
		t.Errorf("the event reads %+v", event)
	}
	if event.Source != (notification.ObjectRef{
		APIGroup: "", Kind: notification.KindApplication, Namespace: "apps", Name: "shop",
	}) {
		t.Errorf("the event source reads %+v", event.Source)
	}
}

// TestRecordOfDecodesAttempt verifies a native record projects its attempt
// number, result and reason (NOTIFY-C-3).
func TestRecordOfDecodesAttempt(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "delivery-abc-2"},
		"spec": map[string]any{
			"channel":      "hooks",
			"subscription": "apps",
			"source": map[string]any{
				"kind": notification.KindApplication, "namespace": "apps", "name": "shop",
			},
			"attempt": int64(2),
			"result":  notification.ResultFailed,
			"reason":  CodeCredentialUseForbidden,
		},
	}}
	record, err := recordOf(object)
	if err != nil {
		t.Fatalf("project the record: %v", err)
	}
	if record.Name != "delivery-abc-2" || record.Spec.Attempt != 2 ||
		record.Spec.Result != notification.ResultFailed ||
		record.Spec.Reason != CodeCredentialUseForbidden {
		t.Errorf("the record reads %+v", record)
	}
}

// TestEventOfSkipsUndatedEvents verifies an event without an observation time
// is not invented as a trigger (NOTIFY-C-2).
func TestEventOfSkipsUndatedEvents(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "shop.1"},
		"involvedObject": map[string]any{
			"kind": notification.KindApplication, "name": "shop",
		},
		"reason": "Failed",
	}}
	if _, ok, err := eventOf(object); err != nil {
		t.Fatalf("project the event: %v", err)
	} else if ok {
		t.Fatalf("an event without a timestamp was projected")
	}
}
