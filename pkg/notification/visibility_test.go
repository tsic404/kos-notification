package notification

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kos-sdk/manifest"
)

const installReference = "oci://registry.kos.tsic.top/system/kos-notification:1.0.0"

// TestRecordVisibilityAndRetention__reads_under_source_visibility verifies a
// record is read under the visibility of its source: the Owner and the Member
// the source names read it while a Guest and an unrelated Member are refused
// with a reason rather than an empty set (NOTIFY-AC-6, NOTIFY-TC-6).
func TestRecordVisibilityAndRetention__reads_under_source_visibility(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)

	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	declaration, err := cluster.Manifest(Identifier)
	if err != nil {
		t.Fatalf("read the installed declaration: %v", err)
	}
	if !slices.ContainsFunc(declaration.Retention, func(entry manifest.Retention) bool {
		return entry.Resource == KindDeliveryRecord && entry.Keep
	}) {
		t.Fatalf("the delivery record is not declared kept on uninstall: %+v", declaration.Retention)
	}

	app := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}
	volume := ObjectRef{Kind: "Volume", Name: "data"}
	members := []string{"alice", "carol"}

	plane := NewControlPlane()
	plane.Served = cluster.Serves
	plane.AddSource(app, Source{Members: members})
	plane.AddSource(volume, Source{Owner: "alice"})
	plane.AddChannel("hooks", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, "")
	plane.AddSubscription("apps", SubscriptionSpec{
		Source: app, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	plane.AddSubscription("volumes", SubscriptionSpec{
		Source: volume, Channels: []string{"hooks"},
	}, createdAt)
	plane.AddEvent(Event{
		Name: "shop.17f0", Source: app, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})
	plane.SetObjectState(volume, []Condition{{
		Type: "Reconciled", Status: "False", Reason: "VolumeLost",
		LastTransitionTime: now.Add(-5 * time.Minute),
	}})

	controller := plane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("delivery round: %v", err)
	}
	appRecords, err := plane.RecordsOf(ctx, app)
	if err != nil {
		t.Fatalf("read the application's records: %v", err)
	}
	volumeRecords, err := plane.RecordsOf(ctx, volume)
	if err != nil {
		t.Fatalf("read the volume's records: %v", err)
	}
	if len(appRecords) != 1 || len(volumeRecords) != 1 {
		t.Fatalf("the round wrote %d application and %d volume records, want one of each",
			len(appRecords), len(volumeRecords))
	}

	reader := RecordReader{Records: plane, Sources: plane, Subscriptions: plane}
	owner := Session{Username: "owner", Role: RoleOwner}
	alice := Session{Username: "alice", Role: RoleMember}
	carol := Session{Username: "carol", Role: RoleMember}
	bob := Session{Username: "bob", Role: RoleMember}
	guest := Session{Username: "guest", Role: RoleGuest}

	for _, session := range []Session{owner, alice, carol} {
		set, err := reader.Read(ctx, session, app)
		if err != nil {
			t.Fatalf("%s reading the application's record was refused: %v", session.Role, err)
		}
		if !set.SourceExists {
			t.Errorf("%s reads the record as a source that does not exist", session.Role)
		}
		if len(set.Records) != 1 || set.Records[0].Name != appRecords[0].Name {
			t.Fatalf("%s reads %+v, want the record %s", session.Role, set.Records, appRecords[0].Name)
		}
		if !set.Records[0].SubscriptionExists {
			t.Errorf("%s reads the record as a deleted subscription", session.Role)
		}
		if set.Records[0].Spec.Source != app {
			t.Errorf("%s reads the record's source as %s", session.Role, set.Records[0].Spec.Source)
		}
	}

	for session, wanted := range map[Session]string{
		bob:   "可见成员",
		guest: "访客可见",
	} {
		_, err := reader.Read(ctx, session, app)
		rejection := refusalOf(t, err)
		if rejection.Code != CodeRecordNotVisible {
			t.Errorf("%s refusal code is %q, want %q", session.Role, rejection.Code, CodeRecordNotVisible)
		}
		if !strings.Contains(rejection.Reason, wanted) {
			t.Errorf("%s refusal reason %q does not name the missing %q", session.Role, rejection.Reason, wanted)
		}
	}

	plane.AddSource(app, Source{Members: members, AllowGuests: true})
	if _, err := reader.Read(ctx, guest, app); err != nil {
		t.Errorf("a guest of an application that admits guests was refused: %v", err)
	}
	plane.AddSource(app, Source{Members: members})

	for _, session := range []Session{owner, alice} {
		set, err := reader.Read(ctx, session, volume)
		if err != nil {
			t.Fatalf("%s reading the volume's record was refused: %v", session.Role, err)
		}
		if len(set.Records) != 1 || set.Records[0].Name != volumeRecords[0].Name {
			t.Fatalf("%s reads %+v, want the record %s", session.Role, set.Records, volumeRecords[0].Name)
		}
	}
	for session, wanted := range map[Session]string{
		carol: "不拥有",
		bob:   "不拥有",
		guest: "不是应用",
	} {
		_, err := reader.Read(ctx, session, volume)
		if rejection := refusalOf(t, err); !strings.Contains(rejection.Reason, wanted) {
			t.Errorf("%s refusal reason %q does not name %q", session.Role, rejection.Reason, wanted)
		}
	}
}

// TestRecordVisibilityAndRetention__deleted_source_keeps_record_marked
// verifies deleting the source application succeeds while its records name it,
// and the records stay readable and marked (NOTIFY-AC-6, NOTIFY-TC-6).
func TestRecordVisibilityAndRetention__deleted_source_keeps_record_marked(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)

	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	app := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}
	plane := NewControlPlane()
	plane.Served = cluster.Serves
	plane.AddSource(app, Source{Members: []string{"alice"}})
	plane.AddChannel("hooks", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, "")
	plane.AddSubscription("apps", SubscriptionSpec{
		Source: app, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	plane.AddEvent(Event{
		Name: "shop.17f0", Source: app, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := plane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("delivery round: %v", err)
	}
	appRecords, err := plane.RecordsOf(ctx, app)
	if err != nil {
		t.Fatalf("read the application's records: %v", err)
	}
	if len(appRecords) != 1 {
		t.Fatalf("the round wrote %d application records, want 1", len(appRecords))
	}

	reader := RecordReader{Records: plane, Sources: plane, Subscriptions: plane}
	owner := Session{Username: "owner", Role: RoleOwner}
	alice := Session{Username: "alice", Role: RoleMember}
	guest := Session{Username: "guest", Role: RoleGuest}

	if err := plane.RemoveSource(app); err != nil {
		t.Fatalf("delete the source application: %v", err)
	}
	set, err := reader.Read(ctx, owner, app)
	if err != nil {
		t.Fatalf("read the records of a deleted source: %v", err)
	}
	if set.SourceExists {
		t.Fatalf("the read reports a deleted source as existing")
	}
	if len(set.Records) != 1 || set.Records[0].Name != appRecords[0].Name {
		t.Fatalf("the deleted source's records read as %+v, want %s", set.Records, appRecords[0].Name)
	}
	if set.Records[0].SourceExists {
		t.Fatalf("the record of a deleted source is not marked")
	}
	for _, session := range []Session{alice, guest} {
		_, err := reader.Read(ctx, session, app)
		if rejection := refusalOf(t, err); !strings.Contains(rejection.Reason, "已不存在") {
			t.Errorf("%s refusal reason %q does not name the deleted source", session.Role, rejection.Reason)
		}
	}
}

// TestRecordVisibilityAndRetention__deleted_subscription_keeps_record_marked
// verifies deleting the subscription keeps its records readable and marked,
// and the deleted subscription owes no further delivery (NOTIFY-AC-6,
// NOTIFY-TC-6, NOTIFY-C-2).
func TestRecordVisibilityAndRetention__deleted_subscription_keeps_record_marked(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)

	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	volume := ObjectRef{Kind: "Volume", Name: "data"}
	plane := NewControlPlane()
	plane.Served = cluster.Serves
	plane.AddSource(volume, Source{Owner: "alice"})
	plane.AddChannel("hooks", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, "")
	plane.AddSubscription("volumes", SubscriptionSpec{
		Source: volume, Channels: []string{"hooks"},
	}, createdAt)
	plane.SetObjectState(volume, []Condition{{
		Type: "Reconciled", Status: "False", Reason: "VolumeLost",
		LastTransitionTime: now.Add(-5 * time.Minute),
	}})

	controller := plane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("delivery round: %v", err)
	}
	volumeRecords, err := plane.RecordsOf(ctx, volume)
	if err != nil {
		t.Fatalf("read the volume's records: %v", err)
	}
	if len(volumeRecords) != 1 {
		t.Fatalf("the round wrote %d volume records, want 1", len(volumeRecords))
	}

	reader := RecordReader{Records: plane, Sources: plane, Subscriptions: plane}
	owner := Session{Username: "owner", Role: RoleOwner}

	plane.RemoveSubscription("volumes")
	set, err := reader.Read(ctx, owner, volume)
	if err != nil {
		t.Fatalf("read the records of a deleted subscription: %v", err)
	}
	if len(set.Records) != 1 || set.Records[0].Name != volumeRecords[0].Name {
		t.Fatalf("the deleted subscription's records read as %+v, want %s", set.Records, volumeRecords[0].Name)
	}
	if set.Records[0].SubscriptionExists {
		t.Fatalf("the record of a deleted subscription is not marked")
	}
	if !set.Records[0].SourceExists {
		t.Fatalf("the volume's record is marked as a deleted source")
	}
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("delivery round after deleting the subscription: %v", err)
	}
	if records, err := plane.RecordsOf(ctx, volume); err != nil || len(records) != 1 {
		t.Fatalf("the deleted subscription produced %d more records: %v", len(records)-1, err)
	}
}

// TestRecordVisibilityAndRetention__disable_stops_new_records_enable_resumes
// verifies disabling the component keeps the records and stops new ones, and
// re-enabling resumes delivery with the existing records unchanged
// (NOTIFY-AC-6, NOTIFY-TC-6, KOSD-C-28).
func TestRecordVisibilityAndRetention__disable_stops_new_records_enable_resumes(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)

	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	app := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}
	plane := NewControlPlane()
	plane.Served = cluster.Serves
	plane.AddSource(app, Source{Members: []string{"alice"}})
	plane.AddChannel("hooks", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, "")
	plane.AddSubscription("apps", SubscriptionSpec{
		Source: app, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	plane.AddEvent(Event{
		Name: "shop.17f0", Source: app, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := plane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("delivery round: %v", err)
	}
	stored := plane.StoredRecords()
	if len(stored) != 1 {
		t.Fatalf("the first round wrote %d records, want 1", len(stored))
	}

	if err := cluster.Disable(Identifier); err != nil {
		t.Fatalf("disable the component: %v", err)
	}
	if cluster.Serves(KindDeliveryRecord) {
		t.Fatalf("a disabled component still serves the delivery record class")
	}
	report, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("delivery round while disabled: %v", err)
	}
	if after := plane.StoredRecords(); len(after) != len(stored) {
		t.Fatalf("a disabled component wrote %d more records", len(after)-len(stored))
	}
	if !slices.ContainsFunc(report.Problems, func(problem string) bool {
		return strings.Contains(problem, "not served")
	}) {
		t.Errorf("the round reports %v, want the unserved class named", report.Problems)
	}

	if err := cluster.Enable(Identifier); err != nil {
		t.Fatalf("enable the component: %v", err)
	}
	if !cluster.Serves(KindDeliveryRecord) {
		t.Fatalf("a re-enabled component does not serve the delivery record class")
	}
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("delivery round after enabling: %v", err)
	}
	resumed := plane.StoredRecords()
	if len(resumed) != len(stored)+1 {
		t.Fatalf("the re-enabled component wrote %d records, want 1", len(resumed)-len(stored))
	}
	if !slices.EqualFunc(resumed[:len(stored)], stored, sameRecord) {
		t.Fatalf("the existing records changed while the component was disabled")
	}
}

// TestRecordVisibilityAndRetention__uninstall_lists_records_as_residuals
// verifies uninstalling keeps the records and lists every one of them as a
// residual (NOTIFY-AC-6, NOTIFY-TC-6, KOSD-C-29).
func TestRecordVisibilityAndRetention__uninstall_lists_records_as_residuals(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)

	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	app := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}
	plane := NewControlPlane()
	plane.Served = cluster.Serves
	plane.AddSource(app, Source{Members: []string{"alice"}})
	plane.AddChannel("hooks", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, "")
	plane.AddSubscription("apps", SubscriptionSpec{
		Source: app, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	plane.AddEvent(Event{
		Name: "shop.17f0", Source: app, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := plane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("delivery round: %v", err)
	}
	resumed := plane.StoredRecords()
	if len(resumed) != 1 {
		t.Fatalf("the round wrote %d records, want 1", len(resumed))
	}

	for _, record := range resumed {
		cluster.Seed(KindDeliveryRecord, recordObject(t, record))
	}
	residuals, err := cluster.Uninstall(Identifier)
	if err != nil {
		t.Fatalf("uninstall the component: %v", err)
	}
	if cluster.Serves(KindDeliveryRecord) {
		t.Fatalf("an uninstalled component still serves the delivery record class")
	}
	kept := make([]string, 0, len(residuals))
	for _, residual := range residuals {
		if residual.Kind != KindDeliveryRecord {
			t.Errorf("the residual list carries a %s, want the delivery records", residual.Kind)
			continue
		}
		name, _ := residual.Object["name"].(string)
		kept = append(kept, name)
	}
	wanted := make([]string, 0, len(resumed))
	for _, record := range resumed {
		wanted = append(wanted, record.Name)
	}
	if !slices.Equal(kept, wanted) {
		t.Fatalf("the residual list carries %v, want the delivery records %v", kept, wanted)
	}
}

// TestDeliveryDetail__invisible_source_reads_no_result verifies a source the
// identity cannot see is not an empty delivery result: the read is refused with
// the missing visibility (NOTIFY-AC-7, NOTIFY-TC-7, NOTIFY-C-6).
func TestDeliveryDetail__invisible_source_reads_no_result(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}

	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	plane := NewControlPlane()
	plane.Served = cluster.Serves
	plane.AddSource(source, Source{Members: []string{"alice"}})
	plane.AddChannel("hooks", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, "")
	plane.AddSubscription("apps", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	plane.AddEvent(Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := plane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}

	reader := RecordReader{Records: plane, Sources: plane, Subscriptions: plane}
	bob := Session{Username: "bob", Role: RoleMember}
	guest := Session{Username: "guest", Role: RoleGuest}
	for session, wanted := range map[Session]string{
		bob:   "可见成员",
		guest: "访客可见",
	} {
		refused, err := reader.Read(ctx, session, source)
		rejection := rejectionOf(t, err)
		if rejection.Code != CodeRecordNotVisible {
			t.Errorf("%s refusal code is %q, want %q", session.Role, rejection.Code, CodeRecordNotVisible)
		}
		if !strings.Contains(rejection.Reason, wanted) {
			t.Errorf("%s refusal reason %q does not name the missing %q", session.Role, rejection.Reason, wanted)
		}
		if len(refused.Records) != 0 {
			t.Errorf("%s reads %d delivery results of a source it cannot see", session.Role, len(refused.Records))
		}
	}
}

// refusalOf reads a refusal and fails the case for any other error, so a read
// answered with records or with an empty set cannot pass for a refusal.
func refusalOf(t *testing.T, err error) *Rejection {
	t.Helper()
	if err == nil {
		t.Fatalf("the read was answered without a refusal")
	}
	rejection := &Rejection{}
	if !errors.As(err, &rejection) {
		t.Fatalf("the read was not refused with a reason: %v", err)
	}
	if strings.TrimSpace(rejection.Reason) == "" {
		t.Fatalf("the refusal carries no reason")
	}
	return rejection
}

// sameRecord reports whether two reads carry the same stored record.
func sameRecord(left, right Record) bool {
	return left.Name == right.Name && left.Spec == right.Spec
}

// recordObject renders one record as the object a residual list carries.
func recordObject(t *testing.T, record Record) map[string]any {
	t.Helper()
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode the record %s: %v", record.Name, err)
	}
	object := map[string]any{}
	if err := json.Unmarshal(encoded, &object); err != nil {
		t.Fatalf("decode the record %s: %v", record.Name, err)
	}
	return object
}
