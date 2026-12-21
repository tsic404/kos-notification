package backend

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// newVersionedRecordClient wraps dynamicfake with the resourceVersion
// increment and stale-update conflict that a real API server provides;
// dynamicfake itself does not enforce them.
func newVersionedRecordClient(t *testing.T) *dynamicfake.FakeDynamicClient {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{DeliveryRecordResource: "DeliveryRecordList"},
	)
	version := 0
	nextVersion := func() string {
		version++
		return strconv.Itoa(version)
	}
	client.PrependReactor("create", DeliveryRecordResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok || action.GetResource() != DeliveryRecordResource {
			return false, nil, nil
		}
		object, ok := create.GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		stored := object.DeepCopy()
		stored.SetResourceVersion(nextVersion())
		if err := client.Tracker().Create(DeliveryRecordResource, stored, action.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, stored.DeepCopy(), nil
	})
	client.PrependReactor("update", DeliveryRecordResource.Resource, func(action clienttesting.Action) (bool, runtime.Object, error) {
		update, ok := action.(clienttesting.UpdateAction)
		if !ok || action.GetResource() != DeliveryRecordResource {
			return false, nil, nil
		}
		object, ok := update.GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		current, err := client.Tracker().Get(DeliveryRecordResource, action.GetNamespace(), object.GetName())
		if err != nil {
			return true, nil, err
		}
		currentObject, ok := current.(*unstructured.Unstructured)
		if !ok {
			return true, nil, errors.New("stored delivery record has an unexpected type")
		}
		if object.GetResourceVersion() == "" || object.GetResourceVersion() != currentObject.GetResourceVersion() {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: notification.APIGroup, Resource: notification.ResourceDeliveryRecord},
				object.GetName(), errors.New("stale resourceVersion"))
		}
		stored := object.DeepCopy()
		stored.SetResourceVersion(nextVersion())
		if err := client.Tracker().Update(DeliveryRecordResource, stored, action.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, stored.DeepCopy(), nil
	})
	return client
}

func recordSpec(triggerKind, channel, result string) notification.RecordSpec {
	spec := notification.RecordSpec{
		TriggerUID: "trigger-1", Channel: channel, ChannelUID: "channel-uid:" + channel,
		Subscription: "apps", SubscriptionUID: "subscription-uid:apps",
		Source:    notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
		SourceUID: "source-uid:shop", AttemptUID: "attempt-1", Attempt: 1,
		At:     time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC),
		Result: result,
	}
	if triggerKind == string(notification.TriggerKindEvent) {
		spec.SourceEventUID = "event-1"
		spec.TriggerChannelUIDs = []string{"channel-uid:c1", "channel-uid:c2"}
	}
	return spec
}

// TestCreateRecord__persists_frozen_targets_and_phase_together verifies the
// first create writes the internal annotations and the frozen target set in
// one operation and reads them back verbatim (NOTIFY-C-2, NOTIFY-C-3).
func TestCreateRecord__persists_frozen_targets_and_phase_together(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name         string
		kind         notification.TriggerKind
		annotations  map[string]string
		wantSnapshot []string
	}{
		{
			name: "Event snapshot in spec",
			kind: notification.TriggerKindEvent,
			annotations: map[string]string{
				notification.RecordAttemptPhaseAnnotation: notification.RecordPhasePrepared,
			},
			wantSnapshot: []string{"channel-uid:c1", "channel-uid:c2"},
		},
		{
			name: "state snapshot in internal annotation",
			kind: notification.TriggerKindState,
			annotations: map[string]string{
				notification.RecordAttemptPhaseAnnotation:      notification.RecordPhasePrepared,
				notification.RecordTargetChannelUIDsAnnotation: `["channel-uid:c1","channel-uid:c2"]`,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := newVersionedRecordClient(t)
			reader, err := NewDynamicReader(client, nil)
			if err != nil {
				t.Fatalf("build the reader: %v", err)
			}
			record := notification.Record{
				Name:        "first-attempt",
				Spec:        recordSpec(string(test.kind), "c1", notification.ResultPending),
				Annotations: maps.Clone(test.annotations),
			}
			created, err := reader.CreateRecord(ctx, record)
			if err != nil {
				t.Fatalf("CreateRecord = %v", err)
			}
			if created.ResourceVersion == "" {
				t.Fatal("CreateRecord returned no resourceVersion")
			}
			if !maps.Equal(created.Annotations, test.annotations) {
				t.Fatalf("created annotations = %v, want %v", created.Annotations, test.annotations)
			}
			creates := 0
			for _, action := range client.Actions() {
				if action.GetVerb() == "create" {
					creates++
				}
			}
			if creates != 1 {
				t.Fatalf("CreateRecord issued %d creates, want one write", creates)
			}

			records, err := reader.Records(ctx, notification.RecordQuery{TriggerUID: "trigger-1"})
			if err != nil {
				t.Fatalf("Records = %v", err)
			}
			if len(records) != 1 {
				t.Fatalf("stored records = %+v, want one", records)
			}
			stored := records[0]
			if stored.ResourceVersion != created.ResourceVersion || !maps.Equal(stored.Annotations, test.annotations) {
				t.Fatalf("read-back metadata = rv %q annotations %v, want rv %q annotations %v",
					stored.ResourceVersion, stored.Annotations, created.ResourceVersion, test.annotations)
			}
			if test.kind == notification.TriggerKindEvent {
				if !slices.Equal(stored.Spec.TriggerChannelUIDs, test.wantSnapshot) ||
					stored.Spec.SourceEventUID != "event-1" {
					t.Fatalf("Event read-back spec = %+v", stored.Spec)
				}
			} else {
				if stored.Spec.SourceEventUID != "" || len(stored.Spec.TriggerChannelUIDs) != 0 {
					t.Fatalf("state read-back spec carries Event-only fields: %+v", stored.Spec)
				}
				storedTargets := []string{}
				if err := json.Unmarshal([]byte(stored.Annotations[notification.RecordTargetChannelUIDsAnnotation]), &storedTargets); err != nil {
					t.Fatalf("decode stored state targets: %v", err)
				}
				if !slices.Equal(storedTargets, []string{"channel-uid:c1", "channel-uid:c2"}) {
					t.Fatalf("stored state targets = %v", storedTargets)
				}
			}
		})
	}
}

// TestUpdateRecord__preserves_metadata_and_rejects_a_stale_claim verifies a
// conditional phase/result update keeps the internal metadata, a second
// controller holding the old resourceVersion gets ErrRecordConflict and cannot
// claim the attempt, and the stored result stays unchanged after the conflict
// (NOTIFY-C-3).
func TestUpdateRecord__preserves_metadata_and_rejects_a_stale_claim(t *testing.T) {
	ctx := context.Background()
	client := newVersionedRecordClient(t)
	reader, err := NewDynamicReader(client, nil)
	if err != nil {
		t.Fatalf("build the reader: %v", err)
	}
	annotations := map[string]string{
		notification.RecordAttemptPhaseAnnotation:      notification.RecordPhasePrepared,
		notification.RecordTargetChannelUIDsAnnotation: `["channel-uid:c1","channel-uid:c2"]`,
		"example.test/keep":                            "preserved",
	}
	record := notification.Record{
		Name:        "first-attempt",
		Spec:        recordSpec(string(notification.TriggerKindState), "c1", notification.ResultPending),
		Annotations: maps.Clone(annotations),
	}
	created, err := reader.CreateRecord(ctx, record)
	if err != nil {
		t.Fatalf("CreateRecord = %v", err)
	}
	listed, err := reader.Records(ctx, notification.RecordQuery{TriggerUID: "trigger-1"})
	if err != nil || len(listed) != 1 {
		t.Fatalf("Records = %+v err %v, want one pending record", listed, err)
	}
	pending := listed[0]
	if pending.ResourceVersion != created.ResourceVersion {
		t.Fatalf("read resourceVersion = %q, want %q", pending.ResourceVersion, created.ResourceVersion)
	}

	firstClaim := pending
	firstClaim.Annotations = maps.Clone(pending.Annotations)
	firstClaim.Annotations[notification.RecordAttemptPhaseAnnotation] = notification.RecordPhaseStarted
	// Omit a non-controller annotation on purpose: the adapter must preserve
	// existing metadata rather than replacing the annotation map.
	delete(firstClaim.Annotations, "example.test/keep")
	claimed, err := reader.UpdateRecord(ctx, firstClaim)
	if err != nil {
		t.Fatalf("claim UpdateRecord = %v", err)
	}
	if claimed.ResourceVersion == pending.ResourceVersion {
		t.Fatalf("resourceVersion did not advance: %q", claimed.ResourceVersion)
	}
	if claimed.Annotations[notification.RecordAttemptPhaseAnnotation] != notification.RecordPhaseStarted ||
		claimed.Annotations[notification.RecordTargetChannelUIDsAnnotation] != `["channel-uid:c1","channel-uid:c2"]` ||
		claimed.Annotations["example.test/keep"] != "preserved" {
		t.Fatalf("claimed annotations = %v, want internal metadata preserved", claimed.Annotations)
	}
	if claimed.Spec.Result != notification.ResultPending {
		t.Fatalf("claimed result = %q, want pending until result write", claimed.Spec.Result)
	}

	staleClaim := pending
	staleClaim.Annotations = maps.Clone(pending.Annotations)
	staleClaim.Annotations[notification.RecordAttemptPhaseAnnotation] = notification.RecordPhaseStarted
	if _, err := reader.UpdateRecord(ctx, staleClaim); !errors.Is(err, notification.ErrRecordConflict) {
		t.Fatalf("stale claim UpdateRecord = %v, want ErrRecordConflict", err)
	}
	afterConflict, err := reader.Records(ctx, notification.RecordQuery{TriggerUID: "trigger-1"})
	if err != nil || len(afterConflict) != 1 {
		t.Fatalf("Records after conflict = %+v err %v", afterConflict, err)
	}
	if afterConflict[0].ResourceVersion != claimed.ResourceVersion ||
		afterConflict[0].Annotations[notification.RecordAttemptPhaseAnnotation] != notification.RecordPhaseStarted ||
		afterConflict[0].Spec.Result != notification.ResultPending {
		t.Fatalf("conflicting update changed the stored record: %+v", afterConflict[0])
	}

	final := claimed
	final.Spec.Result = notification.ResultDelivered
	updated, err := reader.UpdateRecord(ctx, final)
	if err != nil {
		t.Fatalf("result UpdateRecord = %v", err)
	}
	if updated.ResourceVersion == claimed.ResourceVersion {
		t.Fatalf("result resourceVersion did not advance: %q", updated.ResourceVersion)
	}
	if updated.Spec.Result != notification.ResultDelivered ||
		updated.Annotations[notification.RecordAttemptPhaseAnnotation] != notification.RecordPhaseStarted ||
		updated.Annotations[notification.RecordTargetChannelUIDsAnnotation] != `["channel-uid:c1","channel-uid:c2"]` ||
		updated.Annotations["example.test/keep"] != "preserved" {
		t.Fatalf("result update lost metadata or result: %+v", updated)
	}
}
