// Shared fixtures for the migrated acceptance cases: one recording sender,
// object/audit recorders, and the record/attempt helpers the cases share.
package notification_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
	"github.com/tsic404/kos-sdk/extension"
	"github.com/tsic404/kos-sdk/manifest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// sender records every delivery the controller asks it to make and fails the
// channels a case scripted, so a case observes sends and failures at the
// product's sender boundary instead of over a socket.
type sender struct {
	mutex                 sync.Mutex
	attempts              []sendAttempt
	failures              map[string]error
	sequences             map[string][]error
	next                  map[string]int
	subscriptionSequences map[string][]error
	subscriptionNext      map[string]int
}

// sendAttempt is one delivery the controller asked the sender to make.
type sendAttempt struct {
	Channel string
	Secret  string
	Message notification.Message
	Err     error
}

// newSender returns an empty recorder.
func newSender() *sender {
	return &sender{
		failures:              map[string]error{},
		sequences:             map[string][]error{},
		next:                  map[string]int{},
		subscriptionSequences: map[string][]error{},
		subscriptionNext:      map[string]int{},
	}
}

// failChannel makes every delivery to the named channel fail with err.
func (s *sender) failChannel(name string, err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.failures[name] = err
}

// failChannelInOrder makes the named channel's deliveries fail with each error
// in turn, so a case can tell which attempt's reason a record carries.
func (s *sender) failChannelInOrder(name string, errs ...error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.sequences[name] = append([]error(nil), errs...)
	delete(s.failures, name)
}

// failChannelForSubscription makes one subscription's deliveries to one channel
// fail with each error in turn, so two subscriptions sharing a channel keep
// their own attempt sequences while the subscription's other channels are
// unaffected.
func (s *sender) failChannelForSubscription(channel, subscription string, errs ...error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.subscriptionSequences[channel+"\x00"+subscription] = append([]error(nil), errs...)
}

// Send records the attempt and returns the scripted failure.
func (s *sender) Send(_ context.Context, channel notification.Channel, secret string, message notification.Message) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	err := s.failures[channel.Name]
	if sequence := s.sequences[channel.Name]; len(sequence) > 0 {
		index := s.next[channel.Name]
		if index < len(sequence) {
			err = sequence[index]
		}
		s.next[channel.Name] = index + 1
	}
	key := channel.Name + "\x00" + message.Subscription
	if sequence := s.subscriptionSequences[key]; len(sequence) > 0 {
		index := s.subscriptionNext[key]
		if index < len(sequence) {
			err = sequence[index]
		}
		s.subscriptionNext[key] = index + 1
	}
	s.attempts = append(s.attempts, sendAttempt{
		Channel: channel.Name, Secret: secret, Message: message, Err: err,
	})
	return err
}

// attemptsFor returns the attempts made to one channel, in order.
func (s *sender) attemptsFor(channel string) []sendAttempt {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	attempts := []sendAttempt{}
	for _, attempt := range s.attempts {
		if attempt.Channel == channel {
			attempts = append(attempts, attempt)
		}
	}
	return attempts
}

// attemptsForSubscription returns the attempts made to one channel for one
// subscription, in order.
func (s *sender) attemptsForSubscription(channel, subscription string) []sendAttempt {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	attempts := []sendAttempt{}
	for _, attempt := range s.attempts {
		if attempt.Channel == channel && attempt.Message.Subscription == subscription {
			attempts = append(attempts, attempt)
		}
	}
	return attempts
}

// Hits returns how many deliveries one channel accepted.
func (s *sender) Hits(channel string) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	hits := 0
	for _, attempt := range s.attempts {
		if attempt.Channel == channel && attempt.Err == nil {
			hits++
		}
	}
	return hits
}

// Total returns how many deliveries the controller attempted.
func (s *sender) Total() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.attempts)
}

// objectRecorder records the extension objects a write path stores.
type objectRecorder struct {
	written []notification.Object
}

// Put records one object write.
func (r *objectRecorder) Put(_ context.Context, object notification.Object) error {
	r.written = append(r.written, object)
	return nil
}

// classRoute is the control-plane route of one declared class (KOSD-C-12).
func classRoute(kind string) string {
	return "/api/v1/resources/" + kind + "?apiVersion=" + notification.APIGroup + "/" + notification.ObjectVersion
}

// listedChannelKinds reads the channel type list the configuration schema
// declares for the create entry.
func listedChannelKinds(t *testing.T) []string {
	t.Helper()
	declared, err := notification.Validated()
	if err != nil {
		t.Fatalf("the declaration is invalid: %v", err)
	}
	channels, ok := declared.Configuration.Schema["channels"].(map[string]any)
	if !ok {
		t.Fatalf("the schema declares no channel structure")
	}
	properties, ok := channels["properties"].(map[string]any)
	if !ok {
		t.Fatalf("the channel structure declares no properties")
	}
	kind, ok := properties["kind"].(map[string]any)
	if !ok {
		t.Fatalf("the channel structure declares no kind")
	}
	values, ok := kind["enum"].([]any)
	if !ok {
		t.Fatalf("the channel kind carries no type list")
	}
	kinds := make([]string, 0, len(values))
	for _, value := range values {
		text, ok := value.(string)
		if !ok {
			t.Fatalf("the channel type list carries a non-string entry")
		}
		kinds = append(kinds, text)
	}
	return kinds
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

// failingObjects fails every object write.
type failingObjects struct{ err error }

// Put fails the write.
func (f failingObjects) Put(context.Context, notification.Object) error { return f.err }

// auditRecorder collects the audit entries the write path produces.
type auditRecorder struct {
	entries []notification.AuditEntry
}

// Record collects one audit entry.
func (r *auditRecorder) Record(entry notification.AuditEntry) { r.entries = append(r.entries, entry) }

// assertReadSurface holds the read side to KOSD-C-14: the credential store
// reports whether a value is set and has no operation that returns it.
func assertReadSurface(t *testing.T) {
	t.Helper()
	store := reflect.TypeOf((*notification.CredentialStore)(nil)).Elem()
	if store.NumMethod() != 2 {
		t.Fatalf("the credential store exposes %d operations, want Put and Configured", store.NumMethod())
	}
	for index := range store.NumMethod() {
		method := store.Method(index)
		switch method.Name {
		case "Put":
		case "Configured":
			if method.Type.NumOut() != 2 || method.Type.Out(0).Kind() != reflect.Bool {
				t.Fatalf("Configured returns %v, want a boolean and an error", method.Type)
			}
		default:
			t.Fatalf("the credential store exposes %q, which is not a write or a set-check", method.Name)
		}
	}
}

// encode renders one surface as JSON.
func encode(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode a surface: %v", err)
	}
	return string(encoded)
}

// refusalOf reads a refusal and fails the case for any other error, so a read
// answered with records or with an empty set cannot pass for a refusal.
func refusalOf(t *testing.T, err error) *notification.Rejection {
	t.Helper()
	if err == nil {
		t.Fatalf("the read was answered without a refusal")
	}
	rejection := &notification.Rejection{}
	if !errors.As(err, &rejection) {
		t.Fatalf("the read was not refused with a reason: %v", err)
	}
	if strings.TrimSpace(rejection.Reason) == "" {
		t.Fatalf("the refusal carries no reason")
	}
	return rejection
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
