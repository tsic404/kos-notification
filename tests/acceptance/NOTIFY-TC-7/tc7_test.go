// Package notifytc7 verifies that one trigger's delivery detail keeps the
// channels apart and stays out of the desktop notification center
// (NOTIFY-AC-7, NOTIFY-TC-7): a reachable and an unreachable channel of the
// same subscription end independently, the failed channel's attempts and last
// reason stay readable, the record item and its per-channel detail are
// read-only, the kernel event stream the center reads is unchanged by the
// delivery, and an identity that cannot see the source reads no delivery
// result.
package notifytc7

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
	"github.com/tsic404/kos-notification/tests/acceptance/harness"

	"github.com/tsic404/kos-sdk/extension"
	"github.com/tsic404/kos-sdk/manifest"
)

const (
	reference     = "oci://registry.kos.tsic.top/system/kos-notification:1.0.0"
	channelSecret = "hykco-6wm-jqzpevta-misdo"
	maxRounds     = 20
)

// webhook records the deliveries one channel receives.
type webhook struct {
	mutex sync.Mutex
	hits  int
}

// ServeHTTP accepts one delivery.
func (w *webhook) ServeHTTP(response http.ResponseWriter, _ *http.Request) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.hits++
	response.WriteHeader(http.StatusNoContent)
}

// Hits returns how many deliveries the channel received.
func (w *webhook) Hits() int {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.hits
}

// TestTC7DeliveryDetailAndDesktopSeparation delivers one trigger to a reachable
// and an unreachable channel, reads the per-channel results and their detail,
// then checks the read-only record item and the desktop event stream.
func TestTC7DeliveryDetailAndDesktopSeparation(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}

	artifact, archive, err := notification.Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := harness.New()
	if err := cluster.Install(notification.Identifier, reference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	hooks := &webhook{}
	working := httptest.NewServer(hooks)
	defer working.Close()
	// An address nothing listens on: the request is refused, which is what an
	// unreachable channel looks like to the sender (NOTIFY-C-4).
	closed := httptest.NewServer(http.NotFoundHandler())
	unreachable := closed.URL
	closed.Close()

	controlPlane := harness.NewControlPlane()
	controlPlane.Served = cluster.Serves
	// The application names alice as a visible member; bob and the guest are
	// not admitted, so the read boundary can be observed (KOSD-C-59).
	controlPlane.AddSource(source, notification.Source{Members: []string{"alice"}})
	controlPlane.AddChannel("hooks", notification.ChannelSpec{
		Kind: notification.ChannelKindWebhook, Endpoint: working.URL,
	}, channelSecret)
	controlPlane.AddChannel("broken", notification.ChannelSpec{
		Kind: notification.ChannelKindWebhook, Endpoint: unreachable,
	}, channelSecret)
	// One subscription, one trigger, two channels: the channels share the
	// trigger and nothing else (NOTIFY-C-8).
	controlPlane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks", "broken"},
	}, createdAt)
	controlPlane.AddEvent(notification.Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	// The desktop notification center reads the run kernel's recent events; a
	// delivery attempt must not enter that stream (NOTIFY-AC-7, DASH-C-79).
	eventsBefore, err := controlPlane.RecentEvents(ctx, []string{"apps"})
	if err != nil {
		t.Fatalf("read the recent events: %v", err)
	}

	controller := controlPlane.Controller(now)
	first, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if first.Delivered != 1 || first.Failed != 1 {
		t.Fatalf("the trigger's first round reports %+v, want one delivered and one failed channel", first)
	}
	rounds := 1
	for rounds < maxRounds {
		before := len(controlPlane.StoredRecords())
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("delivery round %d: %v", rounds+1, err)
		}
		rounds++
		if len(controlPlane.StoredRecords()) == before {
			break
		}
	}
	if rounds >= maxRounds {
		t.Fatalf("the failed channel still retries after %d rounds", rounds)
	}

	// The reachable channel's terminal result is its own: it delivered once and
	// the other channel's retries did not deliver it again (NOTIFY-C-8).
	delivered := recordsOf(t, controlPlane, "hooks", "apps", source)
	if len(delivered) != 1 {
		t.Fatalf("the reachable channel has %d records, want 1", len(delivered))
	}
	if delivered[0].Spec.Result != notification.ResultDelivered || delivered[0].Spec.Reason != "" {
		t.Fatalf("the reachable channel's record reads %q/%q, want a delivery",
			delivered[0].Spec.Result, delivered[0].Spec.Reason)
	}
	if hits := hooks.Hits(); hits != 1 {
		t.Fatalf("the reachable channel received %d deliveries, want 1", hits)
	}

	// The failed channel keeps one record per attempt up to the bound, every
	// reason readable, and its terminal record carries the last reason
	// (NOTIFY-C-4, NOTIFY-C-8).
	failed := recordsOf(t, controlPlane, "broken", "apps", source)
	if len(failed) != notification.DefaultMaxAttempts {
		t.Fatalf("the failed channel has %d records, want the bound of %d",
			len(failed), notification.DefaultMaxAttempts)
	}
	if attempts := attemptNumbers(failed); !slices.Equal(attempts, sequence(len(failed))) {
		t.Errorf("the failed channel reads the attempts %v, want one record per attempt", attempts)
	}
	for _, record := range failed {
		if record.Spec.Result != notification.ResultFailed {
			t.Errorf("the failed channel's attempt %d reads result %q", record.Spec.Attempt, record.Spec.Result)
		}
		if strings.TrimSpace(record.Spec.Reason) == "" {
			t.Errorf("the failed channel's attempt %d carries no failure reason", record.Spec.Attempt)
		}
		if record.Spec.Source != source || record.Spec.Subscription != "apps" {
			t.Errorf("the failed channel's attempt %d names %s/%q, want the trigger's source and subscription",
				record.Spec.Attempt, record.Spec.Source, record.Spec.Subscription)
		}
	}
	terminal := terminalRecord(failed)
	if terminal.Spec.Attempt != notification.DefaultMaxAttempts ||
		terminal.Spec.Result != notification.ResultFailed || terminal.Spec.Reason == "" {
		t.Fatalf("the failed channel's terminal record reads attempt %d result %q reason %q",
			terminal.Spec.Attempt, terminal.Spec.Result, terminal.Spec.Reason)
	}

	// Each channel's terminal result is its own; reading the whole trigger
	// cannot turn the delivered channel into the failed one or the reverse
	// (NOTIFY-AC-7).
	for _, record := range controlPlane.StoredRecords() {
		switch record.Spec.Channel {
		case "hooks":
			if record.Spec.Result != notification.ResultDelivered {
				t.Errorf("a record of the reachable channel reads result %q", record.Spec.Result)
			}
		case "broken":
			if record.Spec.Result != notification.ResultFailed {
				t.Errorf("a record of the failed channel reads result %q", record.Spec.Result)
			}
		default:
			t.Errorf("a record names the unexpected channel %q", record.Spec.Channel)
		}
	}

	// The record item's value supports the list and the narrow window's
	// per-channel detail from the same projection, and returning to the list
	// reads the same records again (NOTIFY-C-8).
	reporting := notification.Reporting{Records: controlPlane.StoredRecords()}
	value, ok := reporting.Read(notification.ItemDeliveryRecords)
	if !ok {
		t.Fatalf("the page's record item is not readable")
	}
	list, ok := value.([]notification.Record)
	if !ok {
		t.Fatalf("the page's record item reads %T, want the record list", value)
	}
	detail := recordsOfChannel(list, "broken")
	if len(detail) != len(failed) {
		t.Fatalf("the failed channel's detail reads %d records, want %d", len(detail), len(failed))
	}
	if last := detail[len(detail)-1]; last.Spec.Attempt != notification.DefaultMaxAttempts ||
		last.Spec.Result != notification.ResultFailed || last.Spec.Reason != terminal.Spec.Reason {
		t.Errorf("the failed channel's detail ends at attempt %d result %q reason %q, want the terminal record",
			last.Spec.Attempt, last.Spec.Result, last.Spec.Reason)
	}
	for _, record := range detail {
		if record.Spec.Source != source {
			t.Errorf("the failed channel's detail loses the trigger's source: %s", record.Spec.Source)
		}
	}
	back, ok := reporting.Read(notification.ItemDeliveryRecords)
	if !ok {
		t.Fatalf("the record item is not readable after the detail")
	}
	restored, ok := back.([]notification.Record)
	if !ok {
		t.Fatalf("the record item reads %T after the detail, want the record list", back)
	}
	if !slices.Equal(list, restored) {
		t.Errorf("returning from the detail changed the record list")
	}

	// The read path returns the same set to every identity that sees the
	// source, and it marks the source and the subscription as live
	// (NOTIFY-C-6).
	reader := notification.RecordReader{Records: controlPlane, Sources: controlPlane, Subscriptions: controlPlane}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	alice := notification.Session{Username: "alice", Role: notification.RoleMember}
	set, err := reader.Read(ctx, owner, source)
	if err != nil {
		t.Fatalf("the Owner reads the delivery results: %v", err)
	}
	if !set.SourceExists || len(set.Records) != len(delivered)+len(failed) {
		t.Fatalf("the Owner reads %d records with source exists %t, want %d",
			len(set.Records), set.SourceExists, len(delivered)+len(failed))
	}
	for _, view := range set.Records {
		if !view.SourceExists || !view.SubscriptionExists {
			t.Errorf("record %s reads source %t subscription %t", view.Record.Name, view.SourceExists, view.SubscriptionExists)
		}
	}
	if memberSet, err := reader.Read(ctx, alice, source); err != nil {
		t.Errorf("the Member named by the source reads the delivery results: %v", err)
	} else if !slices.Equal(set.Records, memberSet.Records) {
		t.Errorf("the Member reads other delivery results than the Owner")
	}

	// A source the identity cannot see is not an empty delivery result: the
	// read is refused with the missing visibility (NOTIFY-AC-7, NOTIFY-C-6).
	bob := notification.Session{Username: "bob", Role: notification.RoleMember}
	guest := notification.Session{Username: "guest", Role: notification.RoleGuest}
	for session, wanted := range map[notification.Session]string{
		bob:   "可见成员",
		guest: "访客可见",
	} {
		refused, err := reader.Read(ctx, session, source)
		rejection := rejectionOf(t, err)
		if rejection.Code != notification.CodeRecordNotVisible {
			t.Errorf("%s refusal code is %q, want %q", session.Role, rejection.Code, notification.CodeRecordNotVisible)
		}
		if !strings.Contains(rejection.Reason, wanted) {
			t.Errorf("%s refusal reason %q does not name the missing %q", session.Role, rejection.Reason, wanted)
		}
		if len(refused.Records) != 0 {
			t.Errorf("%s reads %d delivery results of a source it cannot see", session.Role, len(refused.Records))
		}
	}

	// The record item is read-only: no modification entry, the read-only
	// reason, no user writer and no declared write route (NOTIFY-C-3,
	// NOTIFY-C-8).
	pages := cluster.Pages()
	page := notificationPage(t, pages)
	item := pageItem(t, page, notification.ItemDeliveryRecords)
	if item.Action != "" {
		t.Errorf("the record item offers the modification entry %q", item.Action)
	}
	if item.Reason != notification.ReasonRecordsReadOnly {
		t.Errorf("the record item reason is %q, want %q", item.Reason, notification.ReasonRecordsReadOnly)
	}
	if item.Reference == "" {
		t.Errorf("the record item carries no reference for the detail")
	}
	for _, role := range []notification.Role{
		notification.RoleOwner, notification.RoleMember, notification.RoleGuest,
	} {
		err := notification.AllowWrite(notification.KindDeliveryRecord, role)
		rejection := &notification.Rejection{}
		if !errors.As(err, &rejection) || rejection.Code != notification.CodeForbidden {
			t.Errorf("%s may modify a delivery record: %v", role, err)
			continue
		}
		if !strings.Contains(rejection.Reason, "投递控制器") {
			t.Errorf("%s rejection does not name the controller-only writer: %q", role, rejection.Reason)
		}
	}
	if writers := notification.DeclaredObjectRoles()[notification.KindDeliveryRecord]; len(writers) != 0 {
		t.Errorf("the record class declares the user writers %v", writers)
	}
	for _, entry := range notification.WriteEntries() {
		if strings.Contains(entry.Path, notification.KindDeliveryRecord) ||
			strings.Contains(entry.Path, notification.ResourceDeliveryRecord) {
			t.Errorf("the page offers the user write entry %q on delivery records", entry.ID)
		}
	}

	// The desktop notification center reads the kernel's recent events, not
	// the delivery records: the rounds added no event, the stream still holds
	// only the trigger's object event, and no attempt appears in it
	// (NOTIFY-AC-7, DASH-C-79).
	eventsAfter, err := controlPlane.RecentEvents(ctx, []string{"apps"})
	if err != nil {
		t.Fatalf("read the recent events after the rounds: %v", err)
	}
	if !slices.Equal(eventsBefore, eventsAfter) {
		t.Fatalf("the delivery rounds changed the stream the notification center reads: %d events before, %d after",
			len(eventsBefore), len(eventsAfter))
	}
	if len(eventsAfter) != 1 {
		t.Fatalf("the notification center reads %d recent events, want the one object event", len(eventsAfter))
	}
	if event := eventsAfter[0]; event.Name != "shop.17f0" || event.Source != source || event.Reason != "Failed" {
		t.Fatalf("the notification center reads %+v, want the trigger's object event", event)
	}
	for _, event := range eventsAfter {
		if strings.HasPrefix(event.Name, "delivery-") {
			t.Errorf("the notification center reads the delivery attempt %q", event.Name)
		}
	}
	for _, record := range controlPlane.StoredRecords() {
		for _, event := range eventsAfter {
			if event.Name == record.Name || strings.Contains(event.Name, record.Spec.Channel) {
				t.Errorf("the delivery attempt %s appears in the notification center as %s", record.Name, event.Name)
			}
		}
	}
	// The product contributes no desktop page, and the delivery controller's
	// declared write scope holds delivery records only, so it cannot publish
	// an attempt to the center (KOSD-C-20, DASH-C-79).
	if page.Location == "desktop" {
		t.Errorf("the notification page is declared at the desktop location %q", page.Location)
	}
	declaration, err := cluster.Manifest(notification.Identifier)
	if err != nil {
		t.Fatalf("read the installed declaration: %v", err)
	}
	delivery, ok := deliveryController(declaration)
	if !ok {
		t.Fatalf("the declaration has no %q controller", notification.ControllerDelivery)
	}
	if !slices.Equal(delivery.Scope.Groups, []string{notification.APIGroup}) {
		t.Errorf("the delivery controller writes the groups %v, want %q only",
			delivery.Scope.Groups, notification.APIGroup)
	}
	if len(delivery.Manages) != 1 || delivery.Manages[0].Kind != notification.KindDeliveryRecord {
		t.Errorf("the delivery controller manages %+v, want %q only",
			delivery.Manages, notification.KindDeliveryRecord)
	}
}

// recordsOf reads the records of one target.
func recordsOf(t *testing.T, controlPlane *harness.ControlPlane, channel, subscription string, source notification.ObjectRef) []notification.Record {
	t.Helper()
	records, err := controlPlane.Records(context.Background(), notification.RecordQuery{
		Channel: channel, Subscription: subscription, Source: source,
	})
	if err != nil {
		t.Fatalf("read the delivery records: %v", err)
	}
	return records
}

// recordsOfChannel reads one channel's detail from the record projection.
func recordsOfChannel(records []notification.Record, channel string) []notification.Record {
	detail := make([]notification.Record, 0, len(records))
	for _, record := range records {
		if record.Spec.Channel == channel {
			detail = append(detail, record)
		}
	}
	return detail
}

// attemptNumbers reads the attempt numbers of one delivery's records in order.
func attemptNumbers(records []notification.Record) []int {
	attempts := make([]int, 0, len(records))
	for _, record := range records {
		attempts = append(attempts, record.Spec.Attempt)
	}
	slices.Sort(attempts)
	return attempts
}

// terminalRecord reads the record of the highest attempt.
func terminalRecord(records []notification.Record) notification.Record {
	terminal := notification.Record{}
	for _, record := range records {
		if record.Spec.Attempt > terminal.Spec.Attempt {
			terminal = record
		}
	}
	return terminal
}

// sequence returns the attempt numbers one delivery makes in order.
func sequence(count int) []int {
	attempts := make([]int, count)
	for index := range attempts {
		attempts[index] = index + 1
	}
	return attempts
}

// rejectionOf reads the product refusal an error carries.
func rejectionOf(t *testing.T, err error) *notification.Rejection {
	t.Helper()
	rejection := &notification.Rejection{}
	if !errors.As(err, &rejection) {
		t.Fatalf("the read was not refused with a product rejection: %v", err)
	}
	return rejection
}

// notificationPage reads the installed notification page through the product's
// own page shape.
func notificationPage(t *testing.T, pages []map[string]any) notification.Page {
	t.Helper()
	if len(pages) != 1 {
		t.Fatalf("the component serves %d pages, want 1", len(pages))
	}
	encoded, err := json.Marshal(pages[0])
	if err != nil {
		t.Fatalf("encode the page: %v", err)
	}
	page := notification.Page{}
	if err := json.Unmarshal(encoded, &page); err != nil {
		t.Fatalf("decode the page: %v", err)
	}
	return page
}

// pageItem reads one declared item of a page.
func pageItem(t *testing.T, page notification.Page, item string) notification.PageItem {
	t.Helper()
	for _, declared := range page.Items {
		if declared.ID == item {
			return declared
		}
	}
	t.Fatalf("the page declares no item %q", item)
	return notification.PageItem{}
}

// deliveryController reads the delivery controller declaration.
func deliveryController(declaration *manifest.ExtensionManifest) (extension.ControllerDeclaration, bool) {
	for _, controller := range declaration.Contributions.Controllers {
		if controller.ID == notification.ControllerDelivery {
			return controller, true
		}
	}
	return extension.ControllerDeclaration{}, false
}
