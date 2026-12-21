package notification_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// eventPlane is a mutable control-plane fixture for the event-trigger cases:
// it can update an event UID's resourceVersion, add channels after acceptance,
// and keep records across a simulated controller restart.
type eventPlane struct {
	mutex          sync.Mutex
	now            time.Time
	subscriptions  map[string]notification.SubscriptionState
	channels       map[string]notification.Channel
	events         map[string]notification.Event
	states         map[notification.ObjectRef]notification.ObjectState
	secrets        map[string]string
	records        []notification.Record
	recordVersion  uint64
	secretRequests map[string]int
	failCreateFor  map[string]bool
	failUpdateFor  map[string]error
	failPhaseFor   map[string]error
	conflictPhase  map[string]bool
	unknownPhase   map[string]error
	failResultFor  map[string]error
	failReadFor    map[string]error
	failUIDFor     map[string]error
	failChannelFor map[string]error
	failUpdate     bool
	failEvents     error
	onSend         func()
	// advanceOnRecordRead moves the clock when the next record query runs, so
	// a case can age an event while a round is already in progress.
	advanceOnRecordRead *time.Time
}

func newEventPlane(now time.Time) *eventPlane {
	return &eventPlane{
		now:            now,
		subscriptions:  map[string]notification.SubscriptionState{},
		channels:       map[string]notification.Channel{},
		events:         map[string]notification.Event{},
		states:         map[notification.ObjectRef]notification.ObjectState{},
		secrets:        map[string]string{},
		secretRequests: map[string]int{},
		failCreateFor:  map[string]bool{},
		failUpdateFor:  map[string]error{},
		failPhaseFor:   map[string]error{},
		conflictPhase:  map[string]bool{},
		unknownPhase:   map[string]error{},
		failResultFor:  map[string]error{},
		failReadFor:    map[string]error{},
		failUIDFor:     map[string]error{},
		failChannelFor: map[string]error{},
	}
}

func (p *eventPlane) setNow(now time.Time) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.now = now
}

func (p *eventPlane) addChannel(name, endpoint, secret string) {
	p.addChannelWithUID(name, "channel-uid:"+name, endpoint, secret)
}

func (p *eventPlane) addChannelWithUID(name, uid, endpoint, secret string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.channels[name] = notification.Channel{
		Name: name, Type: notification.ChannelTypeWebhook, Endpoint: endpoint,
		UID: uid, ConfigVersion: "1.0",
	}
	if secret == "" {
		delete(p.secrets, name)
		return
	}
	p.secrets[name] = secret
}

func (p *eventPlane) addLegacyChannel(name, endpoint string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	channel := notification.ProjectLegacyChannel(name, "webhook", endpoint, true)
	channel.UID = "channel-uid:" + name
	p.channels[name] = channel
	p.secrets[name] = "legacy-secret"
}

func (p *eventPlane) addSubscription(name string, source notification.ObjectRef, channels []string, createdAt time.Time) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.subscriptions[name] = notification.SubscriptionState{
		Name: name, UID: "subscription-uid:" + name, CreatedAt: createdAt,
		Spec: notification.SubscriptionSpec{Source: source, Reasons: []string{"Failed"}, Channels: channels},
	}
}

func (p *eventPlane) setChannels(name string, channels []string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	state := p.subscriptions[name]
	state.Spec.Channels = append([]string(nil), channels...)
	p.subscriptions[name] = state
}

func (p *eventPlane) setEvent(event notification.Event) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.events[event.UID] = event
}

func (p *eventPlane) dropEvent(uid string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	delete(p.events, uid)
}

func (p *eventPlane) advanceClockOnNextRecordRead(now time.Time) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	target := now
	p.advanceOnRecordRead = &target
}

func (p *eventPlane) setState(state notification.ObjectState) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.states[state.Ref] = state
}

func (p *eventPlane) dropChannel(name string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	delete(p.channels, name)
	delete(p.secrets, name)
}

func (p *eventPlane) dropRecordsFor(channel string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	kept := p.records[:0]
	for _, record := range p.records {
		if record.Spec.Channel != channel {
			kept = append(kept, record)
		}
	}
	p.records = kept
}

func (p *eventPlane) setRecord(record notification.Record) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if record.ResourceVersion == "" {
		p.recordVersion++
		record.ResourceVersion = strconv.FormatUint(p.recordVersion, 10)
	}
	record.Annotations = copyStringMap(record.Annotations)
	p.records = append([]notification.Record{record}, p.records...)
}

func (p *eventPlane) failEventReads(err error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.failEvents = err
}

func (p *eventPlane) stored() []notification.Record {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	records := make([]notification.Record, 0, len(p.records))
	for _, record := range p.records {
		records = append(records, copyRecord(record))
	}
	return records
}

func (p *eventPlane) secretReads(channel string) int {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.secretRequests[channel]
}

func (p *eventPlane) controller(sends notification.Sender) *notification.Controller {
	return &notification.Controller{
		Subscriptions: p,
		Channels:      p,
		Events:        p,
		States:        p,
		Secrets:       p,
		Records:       p,
		Sender:        sends,
		Now: func() time.Time {
			p.mutex.Lock()
			defer p.mutex.Unlock()
			return p.now
		},
		Log: slog.New(slog.DiscardHandler),
	}
}

func (p *eventPlane) Subscriptions(context.Context) ([]notification.SubscriptionState, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	subscriptions := make([]notification.SubscriptionState, 0, len(p.subscriptions))
	for _, state := range p.subscriptions {
		subscriptions = append(subscriptions, state)
	}
	sort.Slice(subscriptions, func(left, right int) bool { return subscriptions[left].Name < subscriptions[right].Name })
	return subscriptions, nil
}

func (p *eventPlane) Channel(_ context.Context, name string) (notification.Channel, bool, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if err := p.failChannelFor[name]; err != nil {
		return notification.Channel{}, false, err
	}
	channel, found := p.channels[name]
	return channel, found, nil
}

func (p *eventPlane) ChannelByUID(_ context.Context, uid string) (notification.Channel, bool, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if err := p.failUIDFor[uid]; err != nil {
		return notification.Channel{}, false, err
	}
	for _, channel := range p.channels {
		if channel.UID == uid {
			return channel, true, nil
		}
	}
	return notification.Channel{}, false, nil
}

func (p *eventPlane) RecentEvents(_ context.Context, namespaces []string) ([]notification.Event, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.failEvents != nil {
		return nil, p.failEvents
	}
	events := make([]notification.Event, 0, len(p.events))
	for _, event := range p.events {
		if slices.Contains(namespaces, event.Source.Namespace) {
			events = append(events, event)
		}
	}
	sort.Slice(events, func(left, right int) bool {
		if !events[left].CreationTimestamp.Equal(events[right].CreationTimestamp) {
			return events[left].CreationTimestamp.Before(events[right].CreationTimestamp)
		}
		return events[left].UID < events[right].UID
	})
	return events, nil
}

func (p *eventPlane) ObjectState(_ context.Context, ref notification.ObjectRef) (notification.ObjectState, bool, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	state, found := p.states[ref]
	return state, found, nil
}

func (p *eventPlane) Secret(_ context.Context, channel string) (string, bool, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.secretRequests[channel]++
	secret, found := p.secrets[channel]
	return secret, found, nil
}

func (p *eventPlane) Records(_ context.Context, query notification.RecordQuery) ([]notification.Record, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.advanceOnRecordRead != nil {
		p.now = *p.advanceOnRecordRead
		p.advanceOnRecordRead = nil
	}
	if query.ChannelUID != "" {
		if err := p.failReadFor[query.ChannelUID]; err != nil {
			return nil, err
		}
	}
	records := []notification.Record{}
	for _, record := range p.records {
		if query.TriggerUID != "" && record.Spec.TriggerUID != query.TriggerUID ||
			query.SourceEventUID != "" && record.Spec.SourceEventUID != query.SourceEventUID ||
			query.ChannelUID != "" && record.Spec.ChannelUID != query.ChannelUID ||
			query.Channel != "" && record.Spec.Channel != query.Channel ||
			query.SubscriptionUID != "" && record.Spec.SubscriptionUID != query.SubscriptionUID ||
			query.Subscription != "" && record.Spec.Subscription != query.Subscription ||
			query.Source != (notification.ObjectRef{}) && record.Spec.Source != query.Source {
			continue
		}
		records = append(records, copyRecord(record))
	}
	sort.Slice(records, func(left, right int) bool { return records[left].Name < records[right].Name })
	return records, nil
}

func (p *eventPlane) CreateRecord(_ context.Context, record notification.Record) (notification.Record, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.failCreateFor[record.Spec.Channel] {
		return record, errors.New("record store unavailable")
	}
	for _, stored := range p.records {
		if stored.Name == record.Name {
			return record, notification.ErrRecordExists
		}
	}
	p.recordVersion++
	record.ResourceVersion = strconv.FormatUint(p.recordVersion, 10)
	record.Annotations = copyStringMap(record.Annotations)
	p.records = append(p.records, record)
	return copyRecord(record), nil
}

func (p *eventPlane) UpdateRecord(_ context.Context, record notification.Record) (notification.Record, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.failUpdate {
		return record, errors.New("record update unavailable")
	}
	channel := record.Spec.Channel
	if err := p.failUpdateFor[channel]; err != nil {
		return record, err
	}
	for index := range p.records {
		if p.records[index].Name == record.Name {
			stored := p.records[index]
			claiming := record.Spec.Result == notification.ResultPending &&
				record.Annotations[notification.RecordAttemptPhaseAnnotation] == notification.RecordPhaseStarted &&
				stored.Annotations[notification.RecordAttemptPhaseAnnotation] == notification.RecordPhasePrepared
			if claiming {
				if err := p.failPhaseFor[channel]; err != nil {
					return record, err
				}
				if p.conflictPhase[channel] {
					return record, notification.ErrRecordConflict
				}
			}
			if record.Annotations[notification.RecordAttemptPhaseAnnotation] == notification.RecordPhaseStarted &&
				stored.Annotations[notification.RecordAttemptPhaseAnnotation] == notification.RecordPhasePrepared {
				if err := p.unknownPhase[channel]; err != nil {
					if record.ResourceVersion == "" || record.ResourceVersion != stored.ResourceVersion {
						return record, notification.ErrRecordConflict
					}
					p.recordVersion++
					record.ResourceVersion = strconv.FormatUint(p.recordVersion, 10)
					record.Annotations = copyStringMap(record.Annotations)
					p.records[index] = record
					return record, err
				}
			}
			if record.Spec.Result != notification.ResultPending {
				if err := p.failResultFor[channel]; err != nil {
					return record, err
				}
			}
			if record.ResourceVersion == "" || record.ResourceVersion != stored.ResourceVersion {
				return record, notification.ErrRecordConflict
			}
			p.recordVersion++
			record.ResourceVersion = strconv.FormatUint(p.recordVersion, 10)
			record.Annotations = copyStringMap(record.Annotations)
			p.records[index] = record
			return copyRecord(record), nil
		}
	}
	return record, errors.New("record not stored")
}

func copyStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

func copyRecord(record notification.Record) notification.Record {
	record.Annotations = copyStringMap(record.Annotations)
	return record
}

func baseTriggerTime() time.Time {
	return time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
}

func eventSource() notification.ObjectRef {
	return notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
}

// TestEventTrigger__baselines_on_creation_timestamp_and_one_hour_window pins
// the eligibility rules of NOTIFY-C-2 and KOSD-C-79 with a controlled clock.
func TestEventTrigger__baselines_on_creation_timestamp_and_one_hour_window(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()

	newPlane := func(t *testing.T) (*eventPlane, *sender, *notification.Controller) {
		t.Helper()
		plane := newEventPlane(base)
		plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
		plane.addSubscription("apps", source, []string{"c1"}, base)
		sends := newSender()
		return plane, sends, plane.controller(sends)
	}

	t.Run("before subscription updated afterwards", func(t *testing.T) {
		plane, _, controller := newPlane(t)
		before := notification.Event{
			UID: "event-before", ResourceVersion: "1", Name: "shop.before",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(-time.Second),
		}
		plane.setEvent(before)
		plane.setNow(base.Add(time.Minute))
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("sync the before-subscription event: %v", err)
		}
		before.ResourceVersion = "2"
		plane.setEvent(before)
		plane.setNow(base.Add(2 * time.Minute))
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("sync the updated before-subscription event: %v", err)
		}
		if records := plane.stored(); len(records) != 0 {
			t.Fatalf("an event created before the subscription was delivered: %+v", records)
		}
	})

	t.Run("one hour boundary", func(t *testing.T) {
		plane, _, controller := newPlane(t)
		late := notification.Event{
			UID: "event-late", ResourceVersion: "2", Name: "shop.late",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(10 * time.Second),
		}
		plane.setEvent(late)
		plane.setNow(base.Add(10*time.Second + 60*time.Minute + 5*time.Second))
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("sync the late event: %v", err)
		}
		if records := plane.stored(); len(records) != 0 {
			t.Fatalf("an event at age 60m05s was accepted: %+v", records)
		}
	})

	t.Run("negative age is rejected until the event exists", func(t *testing.T) {
		plane, _, controller := newPlane(t)
		future := notification.Event{
			UID: "event-future", ResourceVersion: "1", Name: "shop.future",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(10 * time.Second),
		}
		plane.setEvent(future)
		plane.setNow(base.Add(5 * time.Second))
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("sync a negative-age event: %v", err)
		}
		if len(plane.stored()) != 0 {
			t.Fatalf("a negative-age event was accepted")
		}
		plane.setNow(base.Add(15 * time.Second))
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("sync the event once inside the window: %v", err)
		}
		if len(plane.stored()) != 1 {
			t.Fatalf("the event was not accepted inside the window")
		}
	})

	t.Run("timely event keeps one trigger across update and restart", func(t *testing.T) {
		plane, sends, controller := newPlane(t)
		timely := notification.Event{
			UID: "event-timely", ResourceVersion: "1", Name: "shop.timely",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(10 * time.Second),
		}
		plane.setEvent(timely)
		// The event is accepted at age 59m50s, inside the one-hour window.
		plane.setNow(timely.CreationTimestamp.Add(59*time.Minute + 50*time.Second))
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("sync the timely event: %v", err)
		}
		records := plane.stored()
		if len(records) != 1 {
			t.Fatalf("the timely event wrote %d records, want 1", len(records))
		}
		triggerUID := expectedTriggerUID("event-timely", "subscription-uid:apps")
		if records[0].Spec.TriggerUID != triggerUID || records[0].Spec.SourceEventUID != "event-timely" ||
			!slices.Equal(records[0].Spec.TriggerChannelUIDs, []string{"channel-uid:c1"}) ||
			!records[0].Spec.At.Equal(timely.CreationTimestamp) {
			t.Fatalf("the timely record reads %+v", records[0].Spec)
		}

		timely.ResourceVersion = "2"
		plane.setEvent(timely)
		plane.setNow(timely.CreationTimestamp.Add(59*time.Minute + 56*time.Second))
		restarted := plane.controller(sends)
		if _, err := restarted.Sync(ctx); err != nil {
			t.Fatalf("sync the updated timely event after restart: %v", err)
		}
		records = plane.stored()
		if len(records) != 1 || sends.Hits("c1") != 1 {
			t.Fatalf("a same-UID update produced %d records and %d sends, want 1/1", len(records), sends.Hits("c1"))
		}
		if records[0].Spec.TriggerUID != triggerUID {
			t.Fatalf("the trigger UID changed across the update: %q", records[0].Spec.TriggerUID)
		}
	})
}

// TestEventTrigger__judges_the_window_at_acceptance_time pins NOTIFY-C-2's
// precise age bounds with a controlled clock: age 59m50s is accepted, age
// 60m00s is refused, and an event queued inside the window whose round reaches
// 60m05s before the first record is written is refused with no marker and no
// send.
func TestEventTrigger__judges_the_window_at_acceptance_time(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()

	newEvent := func() notification.Event {
		return notification.Event{
			UID: "event-window", ResourceVersion: "1", Name: "shop.window",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(10 * time.Second),
		}
	}

	t.Run("age 59m50s is accepted", func(t *testing.T) {
		plane := newEventPlane(base)
		plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
		plane.addSubscription("apps", source, []string{"c1"}, base)
		event := newEvent()
		plane.setEvent(event)
		plane.setNow(event.CreationTimestamp.Add(59*time.Minute + 50*time.Second))
		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("sync the event at age 59m50s: %v", err)
		}
		records := plane.stored()
		if len(records) != 1 || records[0].Spec.Result != notification.ResultDelivered {
			t.Fatalf("the event at age 59m50s wrote %+v, want one delivered record", records)
		}
		if sends.Total() != 1 || report.Delivered != 1 {
			t.Fatalf("the event at age 59m50s sent %d and delivered %d, want 1/1", sends.Total(), report.Delivered)
		}
	})

	t.Run("age 60m00s is refused", func(t *testing.T) {
		plane := newEventPlane(base)
		plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
		plane.addSubscription("apps", source, []string{"c1"}, base)
		event := newEvent()
		plane.setEvent(event)
		plane.setNow(event.CreationTimestamp.Add(60 * time.Minute))
		sends := newSender()
		if _, err := plane.controller(sends).Sync(ctx); err != nil {
			t.Fatalf("sync the event at age 60m00s: %v", err)
		}
		if records := plane.stored(); len(records) != 0 || sends.Total() != 0 {
			t.Fatalf("the event at age 60m00s wrote %d records and sent %d, want none", len(records), sends.Total())
		}
	})

	t.Run("queued in window but accepted at 60m05s is refused", func(t *testing.T) {
		plane := newEventPlane(base)
		plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
		plane.addSubscription("apps", source, []string{"c1"}, base)
		event := newEvent()
		plane.setEvent(event)
		plane.setNow(event.CreationTimestamp.Add(59*time.Minute + 50*time.Second))
		// The round starts inside the window; by the time it has read the
		// event records, the event is five minutes past the boundary.
		plane.advanceClockOnNextRecordRead(event.CreationTimestamp.Add(60*time.Minute + 5*time.Second))
		sends := newSender()
		if _, err := plane.controller(sends).Sync(ctx); err != nil {
			t.Fatalf("sync the delayed event: %v", err)
		}
		if records := plane.stored(); len(records) != 0 || sends.Total() != 0 {
			t.Fatalf("the event delayed to age 60m05s wrote %d records and sent %d, want none", len(records), sends.Total())
		}
	})
}

// TestEventTrigger__waits_for_a_non_empty_channel_set_and_freezes_the_snapshot
// verifies empty sets leave no marker, a channel added inside the window is
// accepted once, and channels added after acceptance never join the trigger
// (NOTIFY-C-2).
func TestEventTrigger__waits_for_a_non_empty_channel_set_and_freezes_the_snapshot(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	plane := newEventPlane(base)
	plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
	plane.addChannel("c2", "https://c2.example.test/hook", "secret-2")
	plane.addLegacyChannel("legacy", "http://internal.example.test/hook")
	plane.addSubscription("apps", source, []string{"legacy"}, base)
	sends := newSender()
	controller := plane.controller(sends)

	event := notification.Event{
		UID: "event-empty", ResourceVersion: "1", Name: "shop.empty",
		Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
		CreationTimestamp: base.Add(10 * time.Second),
	}
	plane.setEvent(event)
	plane.setNow(base.Add(20 * time.Second))
	report, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("sync with an empty deliverable target set: %v", err)
	}
	if len(plane.stored()) != 0 || sends.Total() != 0 {
		t.Fatalf("an empty target set accepted the event: %+v", plane.stored())
	}
	if len(report.Problems) == 0 {
		t.Error("a legacy-only target set reported no problem")
	}

	// Add C1 inside the window; a new version of the same event is accepted
	// and freezes [C1].
	plane.setChannels("apps", []string{"c1"})
	event.ResourceVersion = "2"
	plane.setEvent(event)
	plane.setNow(base.Add(30 * time.Second))
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("sync after adding C1: %v", err)
	}
	records := plane.stored()
	if len(records) != 1 || records[0].Spec.Channel != "c1" ||
		!slices.Equal(records[0].Spec.TriggerChannelUIDs, []string{"channel-uid:c1"}) {
		t.Fatalf("the accepted snapshot reads %+v", records)
	}
	if sends.Hits("c1") != 1 {
		t.Fatalf("C1 received %d deliveries, want 1", sends.Hits("c1"))
	}

	// Add C2 after acceptance; the next version still targets only the frozen
	// snapshot.
	plane.setChannels("apps", []string{"c1", "c2"})
	event.ResourceVersion = "3"
	plane.setEvent(event)
	plane.setNow(base.Add(40 * time.Second))
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("sync after adding C2: %v", err)
	}
	if records := plane.stored(); len(records) != 1 {
		t.Fatalf("a channel added after acceptance joined the trigger: %+v", records)
	}
	if sends.Hits("c2") != 0 {
		t.Fatalf("C2 received %d deliveries after acceptance", sends.Hits("c2"))
	}
}

// TestEventTrigger__restart_backfills_the_snapshot_without_duplicating_work
// verifies a missing snapshot record is filled and an accepted delivery is not
// sent again after a restart (NOTIFY-C-2, NOTIFY-C-3).
func TestEventTrigger__restart_backfills_the_snapshot_without_duplicating_work(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	plane := newEventPlane(base)
	plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
	plane.addChannel("c2", "https://c2.example.test/hook", "secret-2")
	plane.addSubscription("apps", source, []string{"c1", "c2"}, base)
	event := notification.Event{
		UID: "event-restart", ResourceVersion: "1", Name: "shop.restart",
		Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
		CreationTimestamp: base.Add(10 * time.Second),
	}
	plane.setEvent(event)
	plane.setNow(base.Add(20 * time.Second))
	sends := newSender()
	controller := plane.controller(sends)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("accept the event: %v", err)
	}
	if len(plane.stored()) != 2 || sends.Hits("c1") != 1 || sends.Hits("c2") != 1 {
		t.Fatalf("the first round wrote %d records and sent %d/%d", len(plane.stored()), sends.Hits("c1"), sends.Hits("c2"))
	}

	// A restart finds C2's marker missing inside an accepted snapshot and fills
	// it without resending to C1.
	plane.dropRecordsFor("c2")
	restartedSends := newSender()
	restarted := plane.controller(restartedSends)
	if _, err := restarted.Sync(ctx); err != nil {
		t.Fatalf("restart and backfill the snapshot: %v", err)
	}
	records := plane.stored()
	if len(records) != 2 {
		t.Fatalf("the backfilled snapshot has %d records, want 2", len(records))
	}
	if restartedSends.Hits("c1") != 0 || restartedSends.Hits("c2") != 1 {
		t.Fatalf("the restarted controller sent c1=%d c2=%d, want 0/1",
			restartedSends.Hits("c1"), restartedSends.Hits("c2"))
	}
	for _, record := range records {
		if record.Spec.TriggerUID != expectedTriggerUID("event-restart", "subscription-uid:apps") ||
			!slices.Equal(record.Spec.TriggerChannelUIDs, []string{"channel-uid:c1", "channel-uid:c2"}) {
			t.Fatalf("the backfilled record reads %+v", record.Spec)
		}
	}
}

// nameOnlyChannels hides ChannelByUID so a case exercises the stored-name
// fallback of snapshot recovery.
type nameOnlyChannels struct {
	plane *eventPlane
}

func (r nameOnlyChannels) Channel(ctx context.Context, name string) (notification.Channel, bool, error) {
	return r.plane.Channel(ctx, name)
}

// TestEventTrigger__recovers_the_frozen_snapshot_after_the_event_and_targets_change
// verifies accepted event triggers continue from their stored snapshot after
// the event disappeared and the window has passed: a terminal channel gets no
// second send, a failed channel retries, a missing first record is backfilled
// even after the subscription stopped naming the channel, and a newly added
// target never joins (NOTIFY-C-2, NOTIFY-C-3).
func TestEventTrigger__recovers_the_frozen_snapshot_after_the_event_and_targets_change(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	triggerUID := expectedTriggerUID("event-recover", "subscription-uid:apps")
	snapshot := []string{"channel-uid:c1", "channel-uid:c2", "channel-uid:c3"}

	newRecoveryPlane := func(t *testing.T) (*eventPlane, notification.Event) {
		t.Helper()
		plane := newEventPlane(base)
		plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
		plane.addChannel("c2", "https://c2.example.test/hook", "secret-2")
		plane.addChannel("c3", "https://c3.example.test/hook", "secret-3")
		plane.addChannel("c4", "https://c4.example.test/hook", "secret-4")
		plane.addSubscription("apps", source, []string{"c1", "c2", "c3"}, base)
		event := notification.Event{
			UID: "event-recover", ResourceVersion: "1", Name: "shop.recover",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(10 * time.Second),
		}
		plane.setEvent(event)
		plane.setNow(base.Add(20 * time.Second))
		return plane, event
	}

	t.Run("retries and backfills from the snapshot only", func(t *testing.T) {
		plane, event := newRecoveryPlane(t)
		first := newSender()
		first.failChannelInOrder("c2", errors.New("receiver unavailable"))
		if _, err := plane.controller(first).Sync(ctx); err != nil {
			t.Fatalf("accept the event: %v", err)
		}
		if len(plane.stored()) != 3 || first.Hits("c1") != 1 || first.Hits("c2") != 0 || first.Hits("c3") != 1 {
			t.Fatalf("the accepted round wrote %d records and sent c1=%d c2=%d c3=%d",
				len(plane.stored()), first.Hits("c1"), first.Hits("c2"), first.Hits("c3"))
		}

		// The event disappears, the window passes, the subscription stops
		// naming c2 and c3 and adds c4, and c3's first record is missing.
		plane.dropEvent(event.UID)
		plane.setNow(base.Add(3 * time.Hour))
		plane.setChannels("apps", []string{"c1", "c4"})
		plane.dropRecordsFor("c3")

		next := newSender()
		report, err := plane.controller(next).Sync(ctx)
		if err != nil {
			t.Fatalf("recover the accepted snapshot: %v", err)
		}
		if len(report.Problems) != 0 {
			t.Fatalf("the recovery round reports %v, want none", report.Problems)
		}
		if next.Hits("c1") != 0 {
			t.Fatalf("the already delivered channel c1 received %d sends after recovery", next.Hits("c1"))
		}
		if next.Hits("c2") != 1 {
			t.Fatalf("the failed snapshot channel c2 received %d retries, want 1", next.Hits("c2"))
		}
		if next.Hits("c3") != 1 {
			t.Fatalf("the missing snapshot record c3 received %d backfills, want 1", next.Hits("c3"))
		}
		if next.Hits("c4") != 0 {
			t.Fatalf("the channel c4 added after acceptance received %d sends", next.Hits("c4"))
		}

		byChannel := map[string][]notification.Record{}
		for _, record := range plane.stored() {
			spec := record.Spec
			if spec.TriggerUID != triggerUID || spec.SourceEventUID != "event-recover" ||
				!slices.Equal(spec.TriggerChannelUIDs, snapshot) ||
				spec.Source != source || spec.SourceUID != "source-uid:shop" ||
				!spec.At.Equal(event.CreationTimestamp) {
				t.Fatalf("the recovered record reads %+v", spec)
			}
			byChannel[spec.Channel] = append(byChannel[spec.Channel], record)
		}
		if len(byChannel["c1"]) != 1 || byChannel["c1"][0].Spec.Result != notification.ResultDelivered {
			t.Fatalf("c1 records read %+v, want its single accepted delivery", byChannel["c1"])
		}
		if len(byChannel["c2"]) != 2 ||
			byChannel["c2"][0].Spec.Result != notification.ResultFailed ||
			byChannel["c2"][1].Spec.Result != notification.ResultDelivered ||
			byChannel["c2"][1].Spec.Attempt != 2 {
			t.Fatalf("c2 records read %+v, want a failed first attempt and a delivered retry", byChannel["c2"])
		}
		if len(byChannel["c3"]) != 1 || byChannel["c3"][0].Spec.Attempt != 1 ||
			byChannel["c3"][0].Spec.Result != notification.ResultDelivered {
			t.Fatalf("c3 records read %+v, want its backfilled first attempt delivered", byChannel["c3"])
		}
		if len(byChannel["c4"]) != 0 {
			t.Fatalf("the added target c4 left records: %+v", byChannel["c4"])
		}
	})

	t.Run("stored channel names resolve when the reader has no UID lookup", func(t *testing.T) {
		plane, event := newRecoveryPlane(t)
		if _, err := plane.controller(newSender()).Sync(ctx); err != nil {
			t.Fatalf("accept the event: %v", err)
		}
		plane.dropEvent(event.UID)
		plane.setNow(base.Add(3 * time.Hour))
		plane.setChannels("apps", []string{"c1", "c4"})

		next := newSender()
		controller := plane.controller(next)
		controller.Channels = nameOnlyChannels{plane: plane}
		report, err := controller.Sync(ctx)
		if err != nil {
			t.Fatalf("recover with stored channel names: %v", err)
		}
		if len(report.Problems) != 0 {
			t.Fatalf("the name-fallback recovery reports %v, want none", report.Problems)
		}
		if next.Total() != 0 || len(plane.stored()) != 3 {
			t.Fatalf("the delivered snapshot sent %d and holds %d records, want 0/3", next.Total(), len(plane.stored()))
		}
	})

	t.Run("accepted records recover when the event read fails", func(t *testing.T) {
		plane, _ := newRecoveryPlane(t)
		first := newSender()
		first.failChannelInOrder("c2", errors.New("receiver unavailable"))
		if _, err := plane.controller(first).Sync(ctx); err != nil {
			t.Fatalf("accept the event: %v", err)
		}
		if len(plane.stored()) != 3 || first.Hits("c2") != 0 {
			t.Fatalf("the accepted round wrote %d records and delivered c2 %d times, want 3/0",
				len(plane.stored()), first.Hits("c2"))
		}

		// The live event read fails while the subscription, the accepted
		// snapshot and its records remain readable.
		plane.failEventReads(errors.New("event store unavailable"))
		next := newSender()
		report, err := plane.controller(next).Sync(ctx)
		if err == nil {
			t.Fatal("the failed event read was not reported")
		}
		if next.Hits("c1") != 0 || next.Hits("c2") != 1 || next.Hits("c3") != 0 || next.Hits("c4") != 0 {
			t.Fatalf("the recovery round sent c1=%d c2=%d c3=%d c4=%d, want 0/1/0/0",
				next.Hits("c1"), next.Hits("c2"), next.Hits("c3"), next.Hits("c4"))
		}
		if len(report.Problems) == 0 {
			t.Fatal("the failed event read reported no problem")
		}
		byChannel := map[string][]notification.Record{}
		for _, record := range plane.stored() {
			if record.Spec.TriggerUID != triggerUID ||
				!slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
				t.Fatalf("the recovered record reads %+v", record.Spec)
			}
			byChannel[record.Spec.Channel] = append(byChannel[record.Spec.Channel], record)
		}
		if len(byChannel["c1"]) != 1 || len(byChannel["c3"]) != 1 || len(byChannel["c4"]) != 0 {
			t.Fatalf("the recovery round left records %+v, want c1/c3 untouched and no c4", byChannel)
		}
		if len(byChannel["c2"]) != 2 ||
			byChannel["c2"][0].Spec.Result != notification.ResultFailed ||
			byChannel["c2"][1].Spec.Result != notification.ResultDelivered ||
			byChannel["c2"][1].Spec.Attempt != 2 {
			t.Fatalf("c2 records read %+v, want a failed first attempt and a delivered retry", byChannel["c2"])
		}
	})

	t.Run("a deleted snapshot channel is reported without blocking the rest", func(t *testing.T) {
		plane, event := newRecoveryPlane(t)
		first := newSender()
		first.failChannel("c3", errors.New("receiver unavailable"))
		if _, err := plane.controller(first).Sync(ctx); err != nil {
			t.Fatalf("accept the event: %v", err)
		}
		plane.dropRecordsFor("c2")
		plane.dropChannel("c2")
		plane.dropEvent(event.UID)
		plane.setNow(base.Add(3 * time.Hour))
		plane.setChannels("apps", []string{"c1"})

		next := newSender()
		report, err := plane.controller(next).Sync(ctx)
		if err != nil {
			t.Fatalf("recover with a deleted snapshot channel: %v", err)
		}
		if len(report.Problems) == 0 {
			t.Fatal("the deleted snapshot channel reported no problem")
		}
		if next.Hits("c1") != 0 {
			t.Fatalf("the already delivered channel c1 received %d sends", next.Hits("c1"))
		}
		if next.Hits("c3") != 1 {
			t.Fatalf("the unfinished snapshot channel c3 received %d deliveries, want 1", next.Hits("c3"))
		}
		if next.Total() != 1 {
			t.Fatalf("the recovery round sent %d attempts, want only c3", next.Total())
		}
		c3Records := 0
		for _, record := range plane.stored() {
			if record.Spec.Channel == "c2" {
				t.Fatalf("a deleted snapshot channel left a record: %+v", record)
			}
			if record.Spec.Channel == "c3" {
				c3Records++
			}
			if !slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
				t.Fatalf("the snapshot changed during recovery: %+v", record.Spec)
			}
		}
		if c3Records != 2 {
			t.Fatalf("c3 holds %d records, want a failed first attempt and a delivered retry", c3Records)
		}
	})

	t.Run("a live trigger is not advanced twice in one round", func(t *testing.T) {
		plane, _ := newRecoveryPlane(t)
		plane.setChannels("apps", []string{"c1"})
		sends := newSender()
		sends.failChannel("c1", errors.New("receiver unavailable"))
		controller := plane.controller(sends)
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("accept and fail the first attempt: %v", err)
		}
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("retry the live trigger: %v", err)
		}
		attempts := []int{}
		for _, record := range plane.stored() {
			attempts = append(attempts, record.Spec.Attempt)
		}
		slices.Sort(attempts)
		if !slices.Equal(attempts, []int{1, 2}) {
			t.Fatalf("two rounds left attempts %v, want one attempt per round", attempts)
		}
	})
}

// TestEventTrigger__settles_an_interrupted_pending_record verifies a persisted
// Pending record is closed as interrupted and retried under a fresh attempt UID
// (NOTIFY-C-3, NOTIFY-C-11).
func TestEventTrigger__settles_an_interrupted_pending_record(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	plane := newEventPlane(base)
	plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
	plane.addSubscription("apps", source, []string{"c1"}, base)
	event := notification.Event{
		UID: "event-interrupted", ResourceVersion: "1", Name: "shop.interrupted",
		Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
		CreationTimestamp: base.Add(10 * time.Second),
	}
	plane.setEvent(event)
	plane.setNow(base.Add(20 * time.Second))
	triggerUID := expectedTriggerUID("event-interrupted", "subscription-uid:apps")
	plane.setRecord(notification.Record{
		Name: "delivery-interrupted-1",
		Spec: notification.RecordSpec{
			TriggerUID: triggerUID, SourceEventUID: "event-interrupted",
			TriggerChannelUIDs: []string{"channel-uid:c1"},
			Channel:            "c1", ChannelUID: "channel-uid:c1",
			Subscription: "apps", SubscriptionUID: "subscription-uid:apps",
			Source: source, SourceUID: "source-uid:shop",
			AttemptUID: "attempt-old", Attempt: 1,
			At: event.CreationTimestamp, Result: notification.ResultPending,
		},
	})
	sends := newSender()
	controller := plane.controller(sends)
	report, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("settle the interrupted attempt: %v", err)
	}
	records := plane.stored()
	if len(records) != 2 {
		t.Fatalf("the interrupted delivery has %d records, want 2, report %+v", len(records), report)
	}
	var first, second notification.Record
	for _, record := range records {
		if record.Spec.Attempt == 1 {
			first = record
		} else if record.Spec.Attempt == 2 {
			second = record
		}
	}
	if first.Spec.Result != notification.ResultFailed || first.Spec.Reason != notification.ReasonAttemptInterrupted ||
		first.Spec.AttemptUID != "attempt-old" {
		t.Fatalf("the interrupted record reads %+v", first.Spec)
	}
	if second.Spec.Result != notification.ResultDelivered || second.Spec.AttemptUID == "" ||
		second.Spec.AttemptUID == first.Spec.AttemptUID || second.Spec.TriggerUID != triggerUID {
		t.Fatalf("the retried record reads %+v", second.Spec)
	}
	if sends.Hits("c1") != 1 {
		t.Fatalf("the retried attempt sent %d times, want 1", sends.Hits("c1"))
	}
}

// TestEventTrigger__persists_all_pending_records_before_any_send verifies the
// acceptance marker and every channel's first record exist before any external
// side effect (NOTIFY-C-2).
func TestEventTrigger__persists_all_pending_records_before_any_send(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	triggerUID := expectedTriggerUID("event-pending", "subscription-uid:apps")
	snapshot := []string{"channel-uid:c1", "channel-uid:c2"}

	newPlane := func(t *testing.T) (*eventPlane, *notification.Event) {
		t.Helper()
		plane := newEventPlane(base)
		plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
		plane.addChannel("c2", "https://c2.example.test/hook", "secret-2")
		plane.addSubscription("apps", source, []string{"c1", "c2"}, base)
		event := notification.Event{
			UID: "event-pending", ResourceVersion: "1", Name: "shop.pending",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(10 * time.Second),
		}
		plane.setEvent(event)
		plane.setNow(base.Add(20 * time.Second))
		return plane, &event
	}

	t.Run("the first send sees the whole snapshot pending", func(t *testing.T) {
		plane, _ := newPlane(t)
		var pendingAtFirstSend []notification.Record
		sends := 0
		observer := senderFunc(func(notification.Channel, notification.Message) error {
			sends++
			if sends == 1 {
				for _, record := range plane.stored() {
					if record.Spec.Result == notification.ResultPending {
						pendingAtFirstSend = append(pendingAtFirstSend, record)
					}
				}
			}
			return nil
		})
		if _, err := plane.controller(observer).Sync(ctx); err != nil {
			t.Fatalf("deliver the trigger: %v", err)
		}
		if len(pendingAtFirstSend) != 2 {
			t.Fatalf("the first send observed %d pending records, want both snapshot records", len(pendingAtFirstSend))
		}
		seen := map[string]bool{}
		for _, record := range pendingAtFirstSend {
			seen[record.Spec.Channel] = true
			if record.Spec.TriggerUID != triggerUID || record.Spec.SourceEventUID != "event-pending" ||
				!slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
				t.Fatalf("the pending record lacks its acceptance identity: %+v", record.Spec)
			}
		}
		if !seen["c1"] || !seen["c2"] {
			t.Fatalf("the first send observed pending records for %v, want c1 and c2", seen)
		}
	})

	t.Run("a partial snapshot write sends nothing and completes next round", func(t *testing.T) {
		plane, _ := newPlane(t)
		plane.failCreateFor["c2"] = true
		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("sync with one failing record write: %v", err)
		}
		if sends.Total() != 0 {
			t.Fatalf("a partial first snapshot sent %d attempts, want none", sends.Total())
		}
		if len(report.Problems) == 0 {
			t.Fatal("the failed record write reported no problem")
		}
		recorded := plane.stored()
		if len(recorded) != 1 || recorded[0].Spec.Channel != "c1" ||
			recorded[0].Spec.Result != notification.ResultPending {
			t.Fatalf("the partial round stored %+v, want only c1's pending marker", recorded)
		}
		if !slices.Equal(recorded[0].Spec.TriggerChannelUIDs, snapshot) {
			t.Fatalf("the acceptance marker froze %v, want the full snapshot", recorded[0].Spec.TriggerChannelUIDs)
		}

		plane.failCreateFor["c2"] = false
		nextSends := newSender()
		if _, err := plane.controller(nextSends).Sync(ctx); err != nil {
			t.Fatalf("complete the snapshot: %v", err)
		}
		if nextSends.Hits("c1") != 1 || nextSends.Hits("c2") != 1 {
			t.Fatalf("the completing round sent c1=%d c2=%d, want 1/1",
				nextSends.Hits("c1"), nextSends.Hits("c2"))
		}
		records := plane.stored()
		if len(records) != 2 {
			t.Fatalf("the completed snapshot holds %d records, want 2", len(records))
		}
		delivered := map[string]int{}
		for _, record := range records {
			if record.Spec.TriggerUID != triggerUID ||
				!slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
				t.Fatalf("the completed record reads %+v", record.Spec)
			}
			if record.Spec.Attempt != 1 {
				t.Fatalf("the completed record reads attempt %d, want the first effective attempt", record.Spec.Attempt)
			}
			if record.Spec.Result == notification.ResultDelivered {
				delivered[record.Spec.Channel]++
			}
		}
		if delivered["c1"] != 1 || delivered["c2"] != 1 {
			t.Fatalf("the completed snapshot delivered %v, want one per channel", delivered)
		}
	})

	t.Run("sustained record write failures never spend the first attempt", func(t *testing.T) {
		plane, _ := newPlane(t)
		plane.failCreateFor["c2"] = true
		sends := newSender()
		for round := 1; round <= notification.DefaultMaxAttempts+1; round++ {
			report, err := plane.controller(sends).Sync(ctx)
			if err != nil {
				t.Fatalf("round %d with a failing record write: %v", round, err)
			}
			if len(report.Problems) == 0 {
				t.Fatalf("round %d reported no record write problem", round)
			}
			if sends.Total() != 0 {
				t.Fatalf("round %d sent %d attempts while the snapshot was incomplete", round, sends.Total())
			}
		}
		records := plane.stored()
		if len(records) != 1 || records[0].Spec.Channel != "c1" ||
			records[0].Spec.Result != notification.ResultPending || records[0].Spec.Attempt != 1 {
			t.Fatalf("the sustained failure left %+v, want c1's single first-attempt preparation record", records)
		}

		plane.failCreateFor["c2"] = false
		nextSends := newSender()
		if _, err := plane.controller(nextSends).Sync(ctx); err != nil {
			t.Fatalf("complete the snapshot after sustained failures: %v", err)
		}
		if nextSends.Hits("c1") != 1 || nextSends.Hits("c2") != 1 {
			t.Fatalf("the recovered round sent c1=%d c2=%d, want 1/1",
				nextSends.Hits("c1"), nextSends.Hits("c2"))
		}
		records = plane.stored()
		if len(records) != 2 {
			t.Fatalf("the recovered snapshot holds %d records, want 2", len(records))
		}
		for _, record := range records {
			if record.Spec.Attempt != 1 || record.Spec.Result != notification.ResultDelivered ||
				record.Spec.TriggerUID != triggerUID ||
				!slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
				t.Fatalf("the recovered record reads %+v, want first-attempt delivery on the original snapshot", record.Spec)
			}
		}
	})
}

// TestEventTrigger__barrier_uses_the_frozen_snapshot_across_read_failures
// verifies the first-send barrier is judged against the frozen snapshot rather
// than the channels a round happens to resolve: an unreadable target blocks
// every send and leaves preparation markers unspent, while a pending record
// whose send already started is retried under a fresh attempt identity when
// another target's records cannot be read (NOTIFY-C-2, NOTIFY-C-3).
func TestEventTrigger__barrier_uses_the_frozen_snapshot_across_read_failures(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	triggerUID := expectedTriggerUID("event-barrier", "subscription-uid:apps")
	snapshot := []string{"channel-uid:c1", "channel-uid:c2"}

	newPlane := func(t *testing.T) (*eventPlane, notification.Event) {
		t.Helper()
		plane := newEventPlane(base)
		plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
		plane.addChannel("c2", "https://c2.example.test/hook", "secret-2")
		plane.addSubscription("apps", source, []string{"c1", "c2"}, base)
		event := notification.Event{
			UID: "event-barrier", ResourceVersion: "1", Name: "shop.barrier",
			Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
			CreationTimestamp: base.Add(10 * time.Second),
		}
		plane.setEvent(event)
		plane.setNow(base.Add(20 * time.Second))
		return plane, event
	}

	t.Run("an unreadable snapshot target blocks sends until its first record is durable", func(t *testing.T) {
		plane, _ := newPlane(t)
		plane.failCreateFor["c2"] = true
		firstSends := newSender()
		if _, err := plane.controller(firstSends).Sync(ctx); err != nil {
			t.Fatalf("accept the event with one failing record write: %v", err)
		}
		if firstSends.Total() != 0 {
			t.Fatalf("the partial snapshot sent %d attempts, want none", firstSends.Total())
		}
		prepared := plane.stored()
		if len(prepared) != 1 || prepared[0].Spec.Channel != "c1" ||
			prepared[0].Spec.Result != notification.ResultPending || prepared[0].Spec.Attempt != 1 {
			t.Fatalf("the partial snapshot stored %+v, want c1's first preparation record", prepared)
		}
		preparationUID := prepared[0].Spec.AttemptUID

		// C2 now temporarily cannot be resolved, so its missing first record
		// cannot be proven or backfilled this round.
		plane.failCreateFor["c2"] = false
		plane.failUIDFor["channel-uid:c2"] = errors.New("channel lookup unavailable")
		for round := 1; round <= notification.DefaultMaxAttempts+1; round++ {
			blockedSends := newSender()
			report, err := plane.controller(blockedSends).Sync(ctx)
			if err != nil {
				t.Fatalf("round %d with an unreadable target: %v", round, err)
			}
			if len(report.Problems) == 0 {
				t.Fatalf("round %d with an unreadable target reported no problem", round)
			}
			if blockedSends.Total() != 0 {
				t.Fatalf("round %d sent %d attempts before the snapshot's first records were durable",
					round, blockedSends.Total())
			}
			records := plane.stored()
			if len(records) != 1 || records[0].Spec.Result != notification.ResultPending ||
				records[0].Spec.Attempt != 1 || records[0].Spec.AttemptUID != preparationUID {
				t.Fatalf("round %d changed the preparation record: %+v", round, records)
			}
		}

		delete(plane.failUIDFor, "channel-uid:c2")
		nextSends := newSender()
		if _, err := plane.controller(nextSends).Sync(ctx); err != nil {
			t.Fatalf("complete the snapshot after the target recovers: %v", err)
		}
		if nextSends.Hits("c1") != 1 || nextSends.Hits("c2") != 1 {
			t.Fatalf("the recovered round sent c1=%d c2=%d, want 1/1",
				nextSends.Hits("c1"), nextSends.Hits("c2"))
		}
		records := plane.stored()
		if len(records) != 2 {
			t.Fatalf("the recovered snapshot holds %d records, want 2", len(records))
		}
		for _, record := range records {
			if record.Spec.TriggerUID != triggerUID ||
				!slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) ||
				record.Spec.Attempt != 1 || record.Spec.Result != notification.ResultDelivered {
				t.Fatalf("the recovered record reads %+v, want the first attempt delivered", record.Spec)
			}
			if record.Spec.Channel == "c1" && record.Spec.AttemptUID != preparationUID {
				t.Fatalf("the prepared attempt changed identity: %q, want %q",
					record.Spec.AttemptUID, preparationUID)
			}
		}

		settledSends := newSender()
		if _, err := plane.controller(settledSends).Sync(ctx); err != nil {
			t.Fatalf("replay the delivered snapshot: %v", err)
		}
		if settledSends.Total() != 0 || len(plane.stored()) != 2 {
			t.Fatalf("the delivered snapshot replayed %d sends and %d records",
				settledSends.Total(), len(plane.stored()))
		}
	})

	t.Run("a sent attempt left pending gets a new identity when another target's records are unreadable", func(t *testing.T) {
		plane, _ := newPlane(t)
		plane.failResultFor["c1"] = errors.New("record update unavailable")
		firstSends := newSender()
		if _, err := plane.controller(firstSends).Sync(ctx); err != nil {
			t.Fatalf("send the first attempts: %v", err)
		}
		if firstSends.Hits("c1") != 1 || firstSends.Hits("c2") != 1 {
			t.Fatalf("the first round sent c1=%d c2=%d, want 1/1",
				firstSends.Hits("c1"), firstSends.Hits("c2"))
		}
		before := map[string]notification.Record{}
		for _, record := range plane.stored() {
			before[record.Spec.Channel] = record
		}
		if before["c1"].Spec.Result != notification.ResultPending || before["c1"].Spec.Attempt != 1 ||
			before["c2"].Spec.Result != notification.ResultDelivered {
			t.Fatalf("the first round left c1=%+v c2=%+v", before["c1"].Spec, before["c2"].Spec)
		}
		oldAttemptUID := before["c1"].Spec.AttemptUID

		delete(plane.failResultFor, "c1")
		plane.failReadFor["channel-uid:c2"] = errors.New("record read unavailable")
		nextSends := newSender()
		report, err := plane.controller(nextSends).Sync(ctx)
		if err != nil {
			t.Fatalf("retry while c2's records are unreadable: %v", err)
		}
		if len(report.Problems) == 0 {
			t.Fatal("the unreadable c2 records reported no problem")
		}
		if nextSends.Hits("c1") != 1 || nextSends.Hits("c2") != 0 {
			t.Fatalf("the recovery round sent c1=%d c2=%d, want 1/0",
				nextSends.Hits("c1"), nextSends.Hits("c2"))
		}
		c1Records := []notification.Record{}
		for _, record := range plane.stored() {
			if record.Spec.Channel == "c1" {
				c1Records = append(c1Records, record)
			}
			if !slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
				t.Fatalf("the snapshot changed during the retry: %+v", record.Spec)
			}
		}
		if len(c1Records) != 2 {
			t.Fatalf("c1 holds %d records, want the interrupted attempt and its retry", len(c1Records))
		}
		byAttempt := map[int]notification.Record{}
		for _, record := range c1Records {
			byAttempt[record.Spec.Attempt] = record
		}
		if byAttempt[1].Spec.Result != notification.ResultFailed ||
			byAttempt[1].Spec.Reason != notification.ReasonAttemptInterrupted ||
			byAttempt[1].Spec.AttemptUID != oldAttemptUID {
			t.Fatalf("the interrupted attempt reads %+v", byAttempt[1].Spec)
		}
		if byAttempt[2].Spec.Result != notification.ResultDelivered ||
			byAttempt[2].Spec.AttemptUID == "" || byAttempt[2].Spec.AttemptUID == oldAttemptUID {
			t.Fatalf("the retry reads %+v, want a fresh attempt identity", byAttempt[2].Spec)
		}

		delete(plane.failReadFor, "channel-uid:c2")
		settledSends := newSender()
		if _, err := plane.controller(settledSends).Sync(ctx); err != nil {
			t.Fatalf("replay the recovered snapshot: %v", err)
		}
		if settledSends.Total() != 0 || len(plane.stored()) != 3 {
			t.Fatalf("the recovered snapshot replayed %d sends and %d records",
				settledSends.Total(), len(plane.stored()))
		}
	})

	t.Run("the attempt bound still stops an interrupted pending attempt", func(t *testing.T) {
		plane, event := newPlane(t)
		common := notification.RecordSpec{
			TriggerUID: triggerUID, SourceEventUID: event.UID,
			TriggerChannelUIDs: snapshot,
			Subscription:       "apps", SubscriptionUID: "subscription-uid:apps",
			Source: source, SourceUID: "source-uid:shop",
			At: event.CreationTimestamp,
		}
		for attempt, result := range []string{
			notification.ResultFailed, notification.ResultFailed, notification.ResultPending,
		} {
			spec := common
			spec.Channel = "c1"
			spec.ChannelUID = "channel-uid:c1"
			spec.Attempt = attempt + 1
			spec.AttemptUID = "attempt-c1-" + strconv.Itoa(attempt+1)
			spec.Result = result
			if result == notification.ResultFailed {
				spec.Reason = "receiver_unavailable"
			}
			plane.setRecord(notification.Record{
				Name: "delivery-bound-c1-" + strconv.Itoa(attempt+1),
				Spec: spec,
			})
		}
		c2Spec := common
		c2Spec.Channel = "c2"
		c2Spec.ChannelUID = "channel-uid:c2"
		c2Spec.Attempt = 1
		c2Spec.AttemptUID = "attempt-c2-1"
		c2Spec.Result = notification.ResultDelivered
		plane.setRecord(notification.Record{Name: "delivery-bound-c2-1", Spec: c2Spec})

		plane.failReadFor["channel-uid:c2"] = errors.New("record read unavailable")
		sends := newSender()
		if _, err := plane.controller(sends).Sync(ctx); err != nil {
			t.Fatalf("settle the terminal pending attempt: %v", err)
		}
		if sends.Total() != 0 {
			t.Fatalf("a pending attempt at the bound sent %d retries, want none", sends.Total())
		}
		c1Records := 0
		for _, record := range plane.stored() {
			if record.Spec.Channel != "c1" {
				continue
			}
			c1Records++
			if record.Spec.Attempt == 3 && (record.Spec.Result != notification.ResultFailed ||
				record.Spec.Reason != notification.ReasonAttemptInterrupted) {
				t.Fatalf("the bound attempt reads %+v, want interrupted", record.Spec)
			}
		}
		if c1Records != 3 {
			t.Fatalf("c1 holds %d records, want the interrupted third attempt with no fourth", c1Records)
		}
	})
}

// senderFunc adapts one function to notification.Sender.
type senderFunc func(channel notification.Channel, message notification.Message) error

func (f senderFunc) Send(_ context.Context, channel notification.Channel, _ string, message notification.Message) error {
	return f(channel, message)
}

// TestStateTrigger__reuses_recorded_channels_and_separates_transitions verifies
// a repeated state creates no new records, channels added later do not join an
// accepted trigger, and a new transition is a new trigger (NOTIFY-C-2,
// NOTIFY-C-3).
func TestStateTrigger__reuses_recorded_channels_and_separates_transitions(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	plane := newEventPlane(base)
	plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
	plane.addChannel("c2", "https://c2.example.test/hook", "secret-2")
	plane.addSubscription("apps", source, []string{"c1"}, base)
	firstTransition := base.Add(time.Minute)
	plane.setState(notification.ObjectState{
		Ref: source, UID: "source-uid:shop",
		Conditions: []notification.Condition{{
			Type: "Ready", Status: "True", Reason: "Succeeded", LastTransitionTime: firstTransition,
		}},
	})
	plane.setNow(base.Add(2 * time.Minute))
	sends := newSender()
	controller := plane.controller(sends)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the first state transition: %v", err)
	}
	records := plane.stored()
	if len(records) != 1 || records[0].Spec.SourceEventUID != "" ||
		len(records[0].Spec.TriggerChannelUIDs) != 0 || !records[0].Spec.At.Equal(firstTransition) {
		t.Fatalf("the state record reads %+v", records)
	}
	firstTrigger := records[0].Spec.TriggerUID

	// A channel added later does not join this trigger, and a replay adds
	// nothing.
	plane.setChannels("apps", []string{"c1", "c2"})
	plane.setNow(base.Add(3 * time.Minute))
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("replay the same state: %v", err)
	}
	if len(plane.stored()) != 1 || sends.Hits("c2") != 0 {
		t.Fatalf("the replayed state added records or targeted C2: %+v", plane.stored())
	}

	// A new transition is a new trigger and targets the current channel set.
	secondTransition := base.Add(4 * time.Minute)
	plane.setState(notification.ObjectState{
		Ref: source, UID: "source-uid:shop",
		Conditions: []notification.Condition{{
			Type: "Ready", Status: "False", Reason: "Failed", LastTransitionTime: secondTransition,
		}},
	})
	plane.setNow(base.Add(5 * time.Minute))
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the changed state: %v", err)
	}
	records = plane.stored()
	if len(records) != 3 {
		t.Fatalf("the changed state left %d records, want 3", len(records))
	}
	triggerGroups := map[string]int{}
	for _, record := range records {
		triggerGroups[record.Spec.TriggerUID]++
		if record.Spec.TriggerUID == firstTrigger && !record.Spec.At.Equal(firstTransition) {
			t.Fatalf("the first trigger has a later record at %s", record.Spec.At)
		}
	}
	if len(triggerGroups) != 2 || triggerGroups[firstTrigger] != 1 {
		t.Fatalf("the trigger groups read %v, want the first trigger alone and a second group", triggerGroups)
	}
	if sends.Hits("c2") != 1 {
		t.Fatalf("the new transition delivered C2 %d times, want 1", sends.Hits("c2"))
	}
}

// TestStateTrigger__completes_a_partial_first_snapshot_without_adding_later_channels
// verifies a state transition whose first records were only partly persisted
// completes both original targets once the store recovers, does not resend a
// delivered channel, never adds a later channel, and keeps Event-only fields
// out of its records (NOTIFY-C-2, NOTIFY-C-3).
func TestStateTrigger__completes_a_partial_first_snapshot_without_adding_later_channels(t *testing.T) {
	ctx := context.Background()
	base := baseTriggerTime()
	source := eventSource()
	plane := newEventPlane(base)
	plane.addChannel("c1", "https://c1.example.test/hook", "secret-1")
	plane.addChannel("c2", "https://c2.example.test/hook", "secret-2")
	plane.addChannel("c3", "https://c3.example.test/hook", "secret-3")
	plane.addSubscription("apps", source, []string{"c1", "c2"}, base)
	transition := base.Add(time.Minute)
	plane.setState(notification.ObjectState{
		Ref: source, UID: "source-uid:shop",
		Conditions: []notification.Condition{{
			Type: "Ready", Status: "True", Reason: "Succeeded", LastTransitionTime: transition,
		}},
	})
	plane.setNow(base.Add(2 * time.Minute))

	plane.failCreateFor["c2"] = true
	for round := 1; round <= 2; round++ {
		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("round %d with a failing record write: %v", round, err)
		}
		if sends.Total() != 0 {
			t.Fatalf("round %d sent %d attempts before the transition's targets were durable",
				round, sends.Total())
		}
		if len(report.Problems) == 0 {
			t.Fatalf("round %d reported no record write problem", round)
		}
	}
	prepared := plane.stored()
	if len(prepared) != 1 || prepared[0].Spec.Channel != "c1" ||
		prepared[0].Spec.Result != notification.ResultPending || prepared[0].Spec.Attempt != 1 {
		t.Fatalf("the partial transition stored %+v, want c1's preparation record", prepared)
	}
	if prepared[0].Spec.SourceEventUID != "" || len(prepared[0].Spec.TriggerChannelUIDs) != 0 {
		t.Fatalf("the state preparation record carries Event fields: %+v", prepared[0].Spec)
	}
	preparationUID := prepared[0].Spec.AttemptUID
	triggerUID := prepared[0].Spec.TriggerUID

	// While the other original target is temporarily unreadable, the round
	// cannot prove the target set is complete and must not spend the prepared
	// attempt.
	plane.failChannelFor["c2"] = errors.New("channel read unavailable")
	blockedSends := newSender()
	blockedReport, err := plane.controller(blockedSends).Sync(ctx)
	if err != nil {
		t.Fatalf("complete the transition with an unreadable target: %v", err)
	}
	if blockedSends.Total() != 0 || len(blockedReport.Problems) == 0 {
		t.Fatalf("the unreadable target round sent %d attempts with %d problems, want 0 and a problem",
			blockedSends.Total(), len(blockedReport.Problems))
	}
	blockedRecords := plane.stored()
	if len(blockedRecords) != 1 || blockedRecords[0].Spec.Result != notification.ResultPending ||
		blockedRecords[0].Spec.Attempt != 1 || blockedRecords[0].Spec.AttemptUID != preparationUID {
		t.Fatalf("the unreadable target round changed the preparation record: %+v", blockedRecords)
	}
	delete(plane.failChannelFor, "c2")

	plane.failCreateFor["c2"] = false
	completingSends := newSender()
	if _, err := plane.controller(completingSends).Sync(ctx); err != nil {
		t.Fatalf("complete the partial transition: %v", err)
	}
	if completingSends.Hits("c1") != 1 || completingSends.Hits("c2") != 1 || completingSends.Hits("c3") != 0 {
		t.Fatalf("the completing round sent c1=%d c2=%d c3=%d, want 1/1/0",
			completingSends.Hits("c1"), completingSends.Hits("c2"), completingSends.Hits("c3"))
	}
	records := plane.stored()
	if len(records) != 2 {
		t.Fatalf("the completed transition holds %d records, want 2", len(records))
	}
	for _, record := range records {
		spec := record.Spec
		if spec.TriggerUID != triggerUID || spec.Attempt != 1 ||
			spec.Result != notification.ResultDelivered || !spec.At.Equal(transition) ||
			spec.SourceEventUID != "" || len(spec.TriggerChannelUIDs) != 0 {
			t.Fatalf("the completed state record reads %+v", spec)
		}
		if spec.Channel == "c1" && spec.AttemptUID != preparationUID {
			t.Fatalf("the prepared state attempt changed identity: %q, want %q",
				spec.AttemptUID, preparationUID)
		}
	}

	// A channel added after the transition was delivered does not join it, and
	// the delivered channels are not sent again.
	plane.setChannels("apps", []string{"c1", "c2", "c3"})
	replaySends := newSender()
	if _, err := plane.controller(replaySends).Sync(ctx); err != nil {
		t.Fatalf("replay the completed transition: %v", err)
	}
	if replaySends.Total() != 0 || len(plane.stored()) != 2 {
		t.Fatalf("the replay sent %d attempts and holds %d records, want none and 2",
			replaySends.Total(), len(plane.stored()))
	}
	if replaySends.Hits("c3") != 0 {
		t.Fatalf("the later-added channel c3 received %d deliveries", replaySends.Hits("c3"))
	}
}
