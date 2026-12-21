package backend

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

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
			"generation":      int64(17),
		},
		"spec": map[string]any{
			"type": "webhook",
			"configuration": map[string]any{
				"endpoint": "https://hooks.example.test/notify",
			},
		},
	}}
	channel, err := channelOf(object)
	if err != nil {
		t.Fatalf("project the channel: %v", err)
	}
	if channel.Name != "hooks" || channel.Type != notification.ChannelTypeWebhook ||
		channel.Endpoint != "https://hooks.example.test/notify" {
		t.Errorf("the channel projection reads %+v", channel)
	}
	if channel.UID != "channel-uid" || channel.ConfigVersion != "17.0" {
		t.Errorf("the channel identity reads %q/%q, want channel-uid/17.0", channel.UID, channel.ConfigVersion)
	}
	if channel.Legacy || !channel.Deliverable() {
		t.Errorf("a compliant channel reads legacy=%v deliverable=%v", channel.Legacy, channel.Deliverable())
	}
}

// TestChannelOfProjectsLegacyChannelsAsReadOnly verifies a channel stored in
// the retained spec.kind/spec.endpoint shape stays readable and is never
// delivered (NOTIFY-C-1, ADR-001).
func TestChannelOfProjectsLegacyChannelsAsReadOnly(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name": "old-hooks", "uid": "legacy-uid", "generation": int64(3),
		},
		"spec": map[string]any{
			"kind":     "webhook",
			"endpoint": "http://internal.example.test/hook",
		},
	}}
	channel, err := channelOf(object)
	if err != nil {
		t.Fatalf("project the legacy channel: %v", err)
	}
	if !channel.Legacy || channel.Deliverable() {
		t.Fatalf("the legacy channel reads legacy=%v deliverable=%v", channel.Legacy, channel.Deliverable())
	}
	if channel.Endpoint != "http://internal.example.test/hook" || channel.ConfigVersion != "3.0" {
		t.Errorf("the legacy channel reads %+v", channel)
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
			"uid":               "subscription-uid",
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
	if state.Name != "apps" || state.UID != "subscription-uid" || !state.CreatedAt.Equal(createdAt) {
		t.Errorf("the subscription reads %q/%q established at %v", state.Name, state.UID, state.CreatedAt)
	}
	if state.Spec.Source.Kind != notification.KindApplication ||
		state.Spec.Source.Name != "shop" || len(state.Spec.Channels) != 1 ||
		state.Spec.Channels[0] != "hooks" {
		t.Errorf("the subscription spec reads %+v", state.Spec)
	}
}

// TestEventOfProjectsInvolvedObject verifies the event read names the source
// object, the reason, the immutable UID and the creation timestamp; series and
// lastTimestamp never decide eligibility (NOTIFY-C-2).
func TestEventOfProjectsInvolvedObject(t *testing.T) {
	observed := time.Date(2026, 12, 7, 9, 59, 0, 0, time.UTC)
	created := observed.Add(-time.Hour)
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Event",
		"metadata": map[string]any{
			"name":              "shop.1",
			"namespace":         "apps",
			"uid":               "event-uid-1",
			"resourceVersion":   "12",
			"creationTimestamp": created.Format(time.RFC3339),
		},
		"involvedObject": map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1", "kind": notification.KindApplication,
			"namespace": "apps", "name": "shop", "uid": "source-uid-1",
		},
		"reason":        "Failed",
		"series":        map[string]any{"lastObservedTime": observed.Format(time.RFC3339)},
		"lastTimestamp": observed.Format(time.RFC3339),
		"count":         int64(9),
	}}
	event, ok, err := eventOf(object)
	if err != nil {
		t.Fatalf("project the event: %v", err)
	}
	if !ok {
		t.Fatalf("the event was skipped")
	}
	if event.Name != "apps/shop.1" || event.UID != "event-uid-1" || event.ResourceVersion != "12" ||
		event.Reason != "Failed" || !event.CreationTimestamp.Equal(created) ||
		event.SourceUID != "source-uid-1" {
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
			"triggerUID":         "trigger-1",
			"sourceEventUID":     "event-1",
			"triggerChannelUIDs": []any{"channel-uid:hooks"},
			"channel":            "hooks",
			"channelUID":         "channel-uid:hooks",
			"subscription":       "apps",
			"subscriptionUID":    "subscription-uid:apps",
			"source": map[string]any{
				"kind": notification.KindApplication, "namespace": "apps", "name": "shop",
			},
			"sourceUID":  "source-uid:shop",
			"attemptUID": "attempt-uid-2",
			"attempt":    int64(2),
			"at":         "2026-12-07T09:59:00Z",
			"result":     notification.ResultFailed,
			"reason":     CodeCredentialUseForbidden,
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
	if record.Spec.TriggerUID != "trigger-1" || record.Spec.SourceEventUID != "event-1" ||
		!slices.Equal(record.Spec.TriggerChannelUIDs, []string{"channel-uid:hooks"}) ||
		record.Spec.ChannelUID != "channel-uid:hooks" || record.Spec.SubscriptionUID != "subscription-uid:apps" ||
		record.Spec.SourceUID != "source-uid:shop" || record.Spec.AttemptUID != "attempt-uid-2" ||
		record.Spec.At.IsZero() {
		t.Errorf("the record identity is incomplete: %+v", record.Spec)
	}
}

// TestEventOfSkipsUndatedEvents verifies an event without an observation time
// is not invented as a trigger (NOTIFY-C-2).
func TestEventOfSkipsUndatedEvents(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "shop.1", "uid": "event-1"},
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

// TestEventOfSkipsEventsWithoutUID verifies an event without its immutable UID
// cannot form a trigger key (NOTIFY-C-2).
func TestEventOfSkipsEventsWithoutUID(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name": "shop.1", "creationTimestamp": "2026-12-07T09:59:00Z",
		},
		"involvedObject": map[string]any{"kind": notification.KindApplication, "name": "shop"},
		"reason":         "Failed",
	}}
	if _, ok, err := eventOf(object); err != nil || ok {
		t.Fatalf("eventOf = ok %v err %v, want skipped", ok, err)
	}
}

// TestChannelOfIncludesCredentialRevision verifies NOTIFY-C-10's credential
// half: a credential-only change does not touch the channel specification, so
// the projected config version must also carry the control plane's credential
// revision.
func TestChannelOfIncludesCredentialRevision(t *testing.T) {
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindChannel,
		"metadata": map[string]any{
			"name":            "hooks",
			"uid":             "channel-uid",
			"resourceVersion": "17",
			"generation":      int64(17),
			"annotations": map[string]any{
				notification.CredentialRevisionAnnotation: "2",
			},
		},
		"spec": map[string]any{
			"type": "webhook",
			"configuration": map[string]any{
				"endpoint": "https://hooks.example.test/notify",
			},
		},
	}}
	channel, err := channelOf(object)
	if err != nil {
		t.Fatalf("project the channel: %v", err)
	}
	if channel.ConfigVersion != "17.2" {
		t.Fatalf("config version = %q, want 17.2", channel.ConfigVersion)
	}

	delete(object.Object["metadata"].(map[string]any), "annotations")
	channel, err = channelOf(object)
	if err != nil {
		t.Fatalf("project the channel without a revision: %v", err)
	}
	if channel.ConfigVersion != "17.0" {
		t.Fatalf("config version without a credential revision = %q, want 17.0", channel.ConfigVersion)
	}
}

// eventObject builds one core Event about a source object.
func eventObject(namespace, name, source, reason string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Event",
		"metadata": map[string]any{
			"name": name, "namespace": namespace,
			"uid":               namespace + "/" + name,
			"creationTimestamp": "2026-12-07T09:00:00Z",
		},
		"involvedObject": map[string]any{
			"apiVersion": "kos.tsic.top/v1beta1", "kind": notification.KindApplication,
			"namespace": namespace, "name": source, "uid": "source-uid:" + source,
		},
		"reason": reason,
	}}
}

// TestRecentEvents__lists_each_namespace_without_a_cluster_read pins the
// adapter to per-namespace reads: every list it issues names a namespace, so no
// request ever asks for a cluster-wide event stream (KOSD-C-118).
func TestRecentEvents__lists_each_namespace_without_a_cluster_read(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{EventResource: "EventList"},
		eventObject("apps", "shop.1", "shop", "Failed"),
		eventObject("team-a", "blog.1", "blog", "Failed"),
	)
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	events, err := reader.RecentEvents(context.Background(), []string{"apps", "team-a"})
	if err != nil {
		t.Fatalf("read the events: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("events = %+v, want one per namespace", events)
	}
	listed := map[string]bool{}
	for _, action := range client.Actions() {
		if action.GetVerb() != "list" {
			continue
		}
		namespace := action.GetNamespace()
		if namespace == "" {
			t.Fatalf("the adapter issued a cluster-wide list: %+v", action)
		}
		listed[namespace] = true
	}
	for _, namespace := range []string{"apps", "team-a"} {
		if !listed[namespace] {
			t.Fatalf("the adapter did not list %s: %v", namespace, listed)
		}
	}
}

// TestRecentEvents__skips_a_namespace_outside_the_read_grant pins the refusal
// boundary: a namespace the identity may not read is skipped instead of failing
// the whole round, and no cluster-wide list stands in for it (KOSD-C-118).
func TestRecentEvents__skips_a_namespace_outside_the_read_grant(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{EventResource: "EventList"},
		eventObject("apps", "shop.1", "shop", "Failed"),
	)
	client.PrependReactor("list", "events", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() == "other" {
			return true, nil, apierrors.NewForbidden(
				schema.GroupResource{Resource: "events"}, "", errors.New("outside the read grant"))
		}
		return false, nil, nil
	})
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	events, err := reader.RecentEvents(context.Background(), []string{"apps", "other"})
	if err != nil {
		t.Fatalf("one refused namespace stopped the round: %v", err)
	}
	if len(events) != 1 || events[0].Name != "apps/shop.1" {
		t.Fatalf("events = %+v, want the authorized namespace's event", events)
	}
}

// TestSourceResource__resolves_a_source_that_names_its_group pins the source
// resolution: a reference written with an apiVersion resolves to the same
// resource as one written with the bare group, through the mapper when it has
// the class and by the kernel class table otherwise (NOTIFY-C-2).
func TestSourceResource__resolves_a_source_that_names_its_group(t *testing.T) {
	mapper := apimeta.NewDefaultRESTMapper([]schema.GroupVersion{{Group: notification.APIGroup, Version: notification.ObjectVersion}})
	mapper.Add(schema.GroupVersionKind{
		Group: notification.APIGroup, Version: notification.ObjectVersion, Kind: notification.KindChannel,
	}, apimeta.RESTScopeNamespace)
	reader := &DynamicReader{Mapper: mapper}

	cases := map[string]struct {
		ref  notification.ObjectRef
		want schema.GroupVersionResource
	}{
		"versioned extension group": {
			ref: notification.ObjectRef{
				APIGroup: notification.APIGroup + "/" + notification.ObjectVersion, Kind: notification.KindChannel,
			},
			want: ChannelResource,
		},
		"versioned kernel group": {
			ref: notification.ObjectRef{
				APIGroup: applicationGroup + "/v1beta1", Kind: notification.KindApplication,
			},
			want: schema.GroupVersionResource{Group: applicationGroup, Version: "v1beta1", Resource: "applications"},
		},
		"bare kernel group": {
			ref:  notification.ObjectRef{APIGroup: applicationGroup, Kind: notification.KindApplication},
			want: schema.GroupVersionResource{Group: applicationGroup, Version: "v1beta1", Resource: "applications"},
		},
	}
	for name, test := range cases {
		got, err := reader.sourceResource(test.ref)
		if err != nil {
			t.Fatalf("%s: resolve: %v", name, err)
		}
		if got != test.want {
			t.Fatalf("%s: resolved %v, want %v", name, got, test.want)
		}
	}
}
