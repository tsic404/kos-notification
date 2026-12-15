// Package controllerlifecycle verifies the fault, recovery and stop slice
// NOTIFY-AC-8 declares: a stopped backend reports itself not ready and leaves its
// delivered records unchanged; a recovery activation delivers a new trigger
// without resending settled deliveries, replaying an event from the gap, or
// dropping an accepted retry; a stop finishes the attempt that is already in
// flight and starts no new one; and uninstall keeps the records as residuals
// (NOTIFY-AC-8, NOTIFY-TC-9).
//
// The kernel's projection of the managed objects as Reconciled Unknown is
// kosd's (KOSD-C-110) and is verified by its own case; this package asserts the
// product's readiness signal, the actual observation activation, and keeps the
// stored results untouched.
package controllerlifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/backend"
	"github.com/tsic404/kos-notification/pkg/notification"
)

const (
	installID = "install-5062"
	secret    = "ywdra-2p8v1n0e-4q9d-0y3g-wd2ewh-6c1f5j"
	channelID = "channel-uid-hooks"
	version   = "17"
)

// lifecycleFixture is one installed release with one reachable channel and one
// subscription to the application source both scenarios use.
type lifecycleFixture struct {
	release *harness.Release
	working *harness.Destination
	source  notification.ObjectRef
}

// newLifecycleFixture installs the release, configures a channel and a
// subscription through the product's write path, and starts the backend. The
// private endpoint activates the controller when it becomes ready; the case
// dates its events from that activation.
func newLifecycleFixture(t *testing.T, now time.Time) *lifecycleFixture {
	t.Helper()
	fixture := &lifecycleFixture{
		working: harness.NewDestination(),
		source:  notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
	}
	t.Cleanup(fixture.working.Close)
	release, err := harness.NewRelease(t.TempDir(), now)
	if err != nil {
		t.Fatalf("build the release fixture: %v", err)
	}
	t.Cleanup(release.Close)
	fixture.release = release
	release.Image = harness.ReleaseImage
	if err := release.Install(); err != nil {
		t.Fatalf("install the release package: %v", err)
	}
	release.Credentials.Approve(installID)
	release.Credentials.AddChannel(harness.CredentialChannel{
		Name: "hooks", UID: channelID, Destination: fixture.working.URL(),
		ConfigVersion: version, Install: installID,
	})
	release.Plane.AddNativeChannel("hooks",
		notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: fixture.working.URL()},
		channelID, version)
	writers := notification.Writers{
		Objects:     &discardObjects{},
		Credentials: harness.CredentialWriter{Plane: release.Credentials},
	}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	if _, err := writers.WriteChannel(context.Background(), owner, notification.ChannelWrite{
		Name:       "hooks",
		Spec:       notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: fixture.working.URL()},
		Credential: secret,
	}); err != nil {
		t.Fatalf("write the channel: %v", err)
	}
	release.Plane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: fixture.source, Reasons: []string{"Failed", "Fault", "Recovered"},
		Channels: []string{"hooks"},
	}, now.Add(-time.Hour))
	if err := release.Start(context.Background()); err != nil {
		t.Fatalf("start the release: %v", err)
	}
	return fixture
}

// discardObjects accepts the configuration writes the fixture does not read
// back.
type discardObjects struct{}

// Put accepts one object write.
func (discardObjects) Put(context.Context, notification.Object) error { return nil }

// addEvent appends one recent event to the control plane's stream.
func (f *lifecycleFixture) addEvent(name, reason string, at time.Time) {
	f.release.Plane.AddEvent(notification.Event{
		Name: name, Source: f.source, Reason: reason, LastSeen: at,
	})
}

// trigger runs one round through the private endpoint.
func (f *lifecycleFixture) trigger(t *testing.T, name string) {
	t.Helper()
	status, body, err := f.release.Trigger(context.Background(), backend.ReconcileRequest{Resource: "events", Name: name})
	if err != nil {
		t.Fatalf("trigger the round: %v", err)
	}
	if status != http.StatusNoContent {
		t.Fatalf("the trigger answered %d: %s", status, body)
	}
}

// recordName is the delivery identity of one event attempt: the trigger kind,
// subscription, channel, source identity and event name, then the attempt
// number. It mirrors the product's record naming so a case can read back one
// event's records by identity instead of by total count.
func recordName(event string, attempt int) string {
	key := strings.Join([]string{
		string(notification.TriggerKindEvent), "apps", "hooks",
		"", notification.KindApplication, "apps", "shop", event,
	}, "/")
	sum := sha256.Sum256([]byte(key))
	return "delivery-" + hex.EncodeToString(sum[:8]) + "-" + strconv.Itoa(attempt)
}

// hasRecord reports whether one named record is stored.
func hasRecord(records []notification.Record, name string) bool {
	for _, record := range records {
		if record.Name == name {
			return true
		}
	}
	return false
}

// TestControllerFault__keeps_delivered_records_and_reports_not_ready stops the
// backend after one delivery and checks that it reports itself not ready, the
// stored results stay, and no round runs (NOTIFY-C-9).
func TestControllerFault__keeps_delivered_records_and_reports_not_ready(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newLifecycleFixture(t, now)
	fixture.addEvent("apps/shop.1", "Failed", now)
	fixture.trigger(t, "apps/shop.1")

	before := fixture.release.Plane.StoredRecords()
	if len(before) != 1 {
		t.Fatalf("the round wrote %d records, want one delivery", len(before))
	}
	rounds := fixture.release.Rounds()
	if err := fixture.release.Stop(); err != nil {
		t.Fatalf("stop the backend: %v", err)
	}

	if fixture.release.Ready() {
		t.Fatalf("the stopped backend reports itself ready")
	}
	if status, err := fixture.release.ReadyProbe(context.Background()); err == nil && status == http.StatusNoContent {
		t.Fatalf("the stopped endpoint still answers 204 on /readyz")
	}
	if after := fixture.release.Plane.StoredRecords(); !reflect.DeepEqual(before, after) {
		t.Fatalf("the fault rewrote the stored records: %+v -> %+v", before, after)
	}

	// A trigger during the fault is refused at the transport and runs no round,
	// so nothing is invented and nothing is queued (KOSD-C-79, KOSD-C-80).
	if _, _, err := fixture.release.Trigger(context.Background(), backend.ReconcileRequest{Resource: "events", Name: "apps/shop.1"}); err == nil {
		t.Fatalf("a stopped backend accepted a trigger")
	}
	if fixture.release.Rounds() != rounds {
		t.Fatalf("a refused trigger ran %d rounds", fixture.release.Rounds()-rounds)
	}
	if hits := fixture.working.Hits(); hits != 1 {
		t.Fatalf("the fault sent %d deliveries, want the one before it", hits)
	}
}

// TestControllerRecovery__delivers_a_new_trigger_without_replaying_fault_events
// stops at T0, records a matching event during the gap, restarts at T1, and
// triggers an event after T1. It checks by event identity that only the settled
// delivery and the post-recovery event were sent and recorded.
func TestControllerRecovery__delivers_a_new_trigger_without_replaying_fault_events(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newLifecycleFixture(t, now)
	fixture.addEvent("apps/shop.1", "Failed", now)
	fixture.trigger(t, "apps/shop.1")

	if err := fixture.release.Stop(); err != nil {
		t.Fatalf("stop the backend: %v", err)
	}
	// T0 < the fault event < T1 (restart readiness) < the new event.
	fixture.addEvent("apps/fault", "Fault", now.Add(time.Minute))
	// The kernel's boundary is older than the restarted endpoint's readiness.
	// The trigger carries it, and the backend keeps its own later boundary.
	fixture.release.SetDispatchSince(now)
	fixture.release.Advance(2 * time.Minute)
	if err := fixture.release.Start(ctx); err != nil {
		t.Fatalf("restart the backend: %v", err)
	}
	restartedAt := now.Add(2 * time.Minute)
	if got := fixture.release.Controller.ActiveSince; !got.Equal(restartedAt) {
		t.Fatalf("the restart activated at %s, want the readiness instant %s", got, restartedAt)
	}
	fixture.release.Advance(time.Minute)
	fixture.addEvent("apps/shop.2", "Recovered", restartedAt.Add(30*time.Second))
	fixture.trigger(t, "apps/shop.2")

	records := fixture.release.Plane.StoredRecords()
	if len(records) != 2 {
		t.Fatalf("the control plane holds %d records, want the settled and the new delivery only", len(records))
	}
	if !hasRecord(records, recordName("apps/shop.1", 1)) {
		t.Fatalf("the settled delivery's record is missing: %+v", records)
	}
	if !hasRecord(records, recordName("apps/shop.2", 1)) {
		t.Fatalf("the post-recovery event's record is missing: %+v", records)
	}
	if hasRecord(records, recordName("apps/fault", 1)) {
		t.Fatalf("the fault-period event was recorded: %+v", records)
	}
	if reasons := fixture.working.Reasons(); !reflect.DeepEqual(reasons, []string{"Failed", "Recovered"}) {
		t.Fatalf("the channel received the events %v, want the settled and the post-recovery event only", reasons)
	}
}

// TestControllerRecovery__resumes_an_accepted_attempt_across_the_activation
// fails one attempt before a stop, restarts after the activation, and checks
// that the same event resumes from attempt 2 with fresh grants until the bound.
func TestControllerRecovery__resumes_an_accepted_attempt_across_the_activation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newLifecycleFixture(t, now)
	fixture.working.SetStatus(http.StatusServiceUnavailable)
	fixture.addEvent("apps/retry", "Failed", now)
	fixture.trigger(t, "apps/retry")
	if records := fixture.release.Plane.StoredRecords(); len(records) != 1 || records[0].Spec.Attempt != 1 {
		t.Fatalf("the pre-fault round wrote %+v, want attempt 1", records)
	}

	if err := fixture.release.Stop(); err != nil {
		t.Fatalf("stop the backend: %v", err)
	}
	fixture.release.Advance(2 * time.Minute)
	if err := fixture.release.Start(ctx); err != nil {
		t.Fatalf("restart the backend: %v", err)
	}
	for round := 2; round <= notification.DefaultMaxAttempts; round++ {
		fixture.trigger(t, "apps/retry")
	}
	fixture.trigger(t, "apps/retry")

	records := fixture.release.Plane.StoredRecords()
	if len(records) != notification.DefaultMaxAttempts {
		t.Fatalf("the resumed delivery wrote %d records, want the bound %d", len(records), notification.DefaultMaxAttempts)
	}
	for index, record := range records {
		if record.Spec.Attempt != index+1 || record.Spec.Result != notification.ResultFailed || record.Spec.Reason != "503" {
			t.Errorf("attempt %d reads attempt=%d %q/%q, want failed/503",
				index+1, record.Spec.Attempt, record.Spec.Result, record.Spec.Reason)
		}
	}
	if hits := fixture.working.Hits(); hits != notification.DefaultMaxAttempts {
		t.Fatalf("the channel received %d attempts, want the bound %d", hits, notification.DefaultMaxAttempts)
	}
	attempts := fixture.release.Credentials.IssuedAttempts()
	if len(attempts) != notification.DefaultMaxAttempts {
		t.Fatalf("the credential entry issued %d attempts, want one per attempt", len(attempts))
	}
	seen := map[string]bool{}
	for _, attempt := range attempts {
		if seen[attempt] {
			t.Fatalf("the resumed delivery reused attempt id %q", attempt)
		}
		seen[attempt] = true
	}
}

// TestControllerRecovery__resumes_dispatch_after_permissions_were_unverified
// keeps the process and listener up while the kernel stops dispatching because
// the installation's permissions are not verified. Readiness keeps answering
// 204, so the case also proves that silence is not the boundary: the next
// trigger carries the kernel's new dispatch interval, and only events after it
// are delivered (KOSD-C-79, KOSD-C-110, KOSD-C-111).
func TestControllerRecovery__resumes_dispatch_after_permissions_were_unverified(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newLifecycleFixture(t, now)
	fixture.release.SetDispatchSince(now)
	fixture.addEvent("apps/shop.1", "Failed", now)
	fixture.trigger(t, "apps/shop.1")

	// The kernel stops dispatching at T0 but the backend keeps answering 204.
	// The fault event lands in that interval; the kernel resumes at T1 after
	// permissions are verified.
	resumedAt := now.Add(3 * time.Minute)
	fixture.release.Advance(3 * time.Minute)
	fixture.addEvent("apps/fault", "Fault", now.Add(time.Minute))
	if status, err := fixture.release.ReadyProbe(ctx); err != nil || status != http.StatusNoContent {
		t.Fatalf("the still-listening backend answered %d/%v", status, err)
	}
	fixture.release.SetDispatchSince(resumedAt)
	fixture.release.Advance(time.Minute)
	fixture.addEvent("apps/shop.2", "Recovered", resumedAt.Add(30*time.Second))
	fixture.trigger(t, "apps/shop.2")

	if got := fixture.release.Controller.ActiveSince; !got.Equal(resumedAt) {
		t.Fatalf("the resumed dispatch activated at %s, want %s", got, resumedAt)
	}
	records := fixture.release.Plane.StoredRecords()
	if len(records) != 2 || !hasRecord(records, recordName("apps/shop.1", 1)) || !hasRecord(records, recordName("apps/shop.2", 1)) {
		t.Fatalf("the records are %+v, want the settled and the post-recovery delivery only", records)
	}
	if hasRecord(records, recordName("apps/fault", 1)) {
		t.Fatalf("the fault-period event was recorded: %+v", records)
	}
	if reasons := fixture.working.Reasons(); !reflect.DeepEqual(reasons, []string{"Failed", "Recovered"}) {
		t.Fatalf("the channel received the events %v, want the settled and the post-recovery event only", reasons)
	}
}

// TestControllerRecovery__resumes_dispatch_after_a_withdrawal_within_two_minutes
// covers the shorter withdrawal path: the kernel withdraws the backend and
// restores it inside the two-minute observation window. The restored dispatch
// interval is still a new boundary, so the event from the withdrawal interval
// is not replayed (KOSD-C-110, KOSD-C-111).
func TestControllerRecovery__resumes_dispatch_after_a_withdrawal_within_two_minutes(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newLifecycleFixture(t, now)
	fixture.release.SetDispatchSince(now)
	fixture.addEvent("apps/shop.1", "Failed", now)
	fixture.trigger(t, "apps/shop.1")

	withdrawnAt := now.Add(90 * time.Second)
	fixture.release.Advance(90 * time.Second)
	fixture.addEvent("apps/fault", "Fault", now.Add(30*time.Second))
	fixture.release.SetDispatchSince(withdrawnAt)
	fixture.release.Advance(30 * time.Second)
	fixture.addEvent("apps/shop.2", "Recovered", withdrawnAt.Add(20*time.Second))
	fixture.trigger(t, "apps/shop.2")

	if got := fixture.release.Controller.ActiveSince; !got.Equal(withdrawnAt) {
		t.Fatalf("the restored dispatch activated at %s, want %s", got, withdrawnAt)
	}
	records := fixture.release.Plane.StoredRecords()
	if len(records) != 2 || !hasRecord(records, recordName("apps/shop.1", 1)) || !hasRecord(records, recordName("apps/shop.2", 1)) {
		t.Fatalf("the records are %+v, want the settled and the post-recovery delivery only", records)
	}
	if hasRecord(records, recordName("apps/fault", 1)) {
		t.Fatalf("the withdrawal-period event was recorded: %+v", records)
	}
	if reasons := fixture.working.Reasons(); !reflect.DeepEqual(reasons, []string{"Failed", "Recovered"}) {
		t.Fatalf("the channel received the events %v, want the settled and the post-recovery event only", reasons)
	}
}

// TestControllerStop__finishes_the_in_flight_attempt_and_refuses_new_triggers
// holds one delivery open, stops the backend while it is in flight, observes
// the product's readiness answer fall while the attempt is still pending, and
// checks that a new matching trigger is refused, no new attempt starts, and the
// data stays.
func TestControllerStop__finishes_the_in_flight_attempt_and_refuses_new_triggers(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newLifecycleFixture(t, now)
	fixture.addEvent("apps/shop.1", "Failed", now)
	fixture.trigger(t, "apps/shop.1")
	rounds := fixture.release.Rounds()

	// One more event, delivered while the endpoint is held, is the in-flight
	// attempt the stop must account for.
	fixture.working.Hold()
	fixture.addEvent("apps/shop.2", "Failed", now)
	triggered := make(chan struct{})
	go func() {
		defer close(triggered)
		_, _, _ = fixture.release.Trigger(ctx, backend.ReconcileRequest{Resource: "events", Name: "apps/shop.2"})
	}()
	select {
	case <-fixture.working.Entered():
	case <-time.After(5 * time.Second):
		t.Fatalf("the in-flight attempt never reached the channel")
	}

	stopped := make(chan error, 1)
	go func() { stopped <- fixture.release.Stop() }()

	// Wait for the product's own readiness answer to fall; the attempt is still
	// held, so this is the moment the exit starts and not after it finished.
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, err := fixture.release.ReadyProbe(ctx)
		if err != nil || status != http.StatusNoContent {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the backend never reported that it stopped accepting rounds")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-stopped:
		t.Fatalf("the stop returned while an attempt was still in flight: %v", err)
	default:
	}

	// A new matching trigger during the exit runs no round and adds no record.
	fixture.addEvent("apps/shop.3", "Failed", now)
	records := fixture.release.Plane.StoredRecords()
	if status, _, err := fixture.release.Trigger(ctx, backend.ReconcileRequest{Resource: "events", Name: "apps/shop.3"}); err == nil && status == http.StatusNoContent {
		t.Fatalf("the exiting backend accepted a new trigger")
	}
	if fixture.release.Rounds() != rounds+1 {
		t.Fatalf("the refused trigger ran %d rounds", fixture.release.Rounds()-rounds-1)
	}
	if after := fixture.release.Plane.StoredRecords(); !reflect.DeepEqual(records, after) {
		t.Fatalf("the refused trigger added records")
	}

	fixture.working.Release()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("stop the backend: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the stop never finished")
	}
	<-triggered

	records = fixture.release.Plane.StoredRecords()
	if len(records) != 2 {
		t.Fatalf("the stop left %d records, want the in-flight attempt's record beside the first", len(records))
	}
	if hits := fixture.working.Hits(); hits != 2 {
		t.Fatalf("the in-flight attempt delivered %d times, want once", hits)
	}

	before := fixture.release.Plane.StoredRecords()
	if _, _, err := fixture.release.Trigger(ctx, backend.ReconcileRequest{Resource: "events", Name: "apps/shop.3"}); err == nil {
		t.Fatalf("the stopped backend accepted a trigger")
	}
	if after := fixture.release.Plane.StoredRecords(); !reflect.DeepEqual(before, after) {
		t.Fatalf("a trigger after the stop added records")
	}

	// Uninstall keeps the records and lists them as residuals (NOTIFY-C-6,
	// KOSD-C-29).
	for _, record := range before {
		fixture.release.Cluster.Seed(notification.KindDeliveryRecord, map[string]any{
			"kind": notification.KindDeliveryRecord,
			"name": record.Name,
			"spec": map[string]any{
				"channel": record.Spec.Channel, "subscription": record.Spec.Subscription,
				"attempt": record.Spec.Attempt, "result": record.Spec.Result, "reason": record.Spec.Reason,
			},
		})
	}
	residuals, err := fixture.release.Cluster.Uninstall(notification.Identifier)
	if err != nil {
		t.Fatalf("uninstall the component: %v", err)
	}
	if len(residuals) != len(before) {
		t.Fatalf("the residual list holds %d records, want %d", len(residuals), len(before))
	}
	for _, residual := range residuals {
		if residual.Kind != notification.KindDeliveryRecord {
			t.Errorf("the residual is %s, want the delivery record", residual.Kind)
		}
	}
}
