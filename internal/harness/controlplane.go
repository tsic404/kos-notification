package harness

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// ControlPlane is a fixture of the control plane the delivery controller reads
// and writes: the channel and subscription objects, the credential store, the
// run kernel's recent event stream and the delivery records. It is a test
// double, not an installation channel and not the run kernel; the acceptance
// cases use it to observe what the controller reads and what it writes.
type ControlPlane struct {
	// Served reports whether one object class is served. A disabled or
	// uninstalled component's class is not served, so no new object of it is
	// written (KOSD-C-19, KOSD-C-28); nil serves every class.
	Served func(kind string) bool

	mutex         sync.Mutex
	events        []notification.Event
	channels      map[string]notification.Channel
	secrets       map[string]string
	subscriptions map[string]notification.SubscriptionState
	states        map[notification.ObjectRef]notification.ObjectState
	sources       map[notification.ObjectRef]notification.Source
	records       []notification.Record
	recordVersion uint64
}

// NewControlPlane returns an empty control plane.
func NewControlPlane() *ControlPlane {
	return &ControlPlane{
		channels:      map[string]notification.Channel{},
		secrets:       map[string]string{},
		subscriptions: map[string]notification.SubscriptionState{},
		states:        map[notification.ObjectRef]notification.ObjectState{},
		sources:       map[notification.ObjectRef]notification.Source{},
	}
}

// Controller returns the delivery controller wired to this control plane, with
// the real webhook sender and the fixture clock.
func (c *ControlPlane) Controller(now time.Time) notification.Controller {
	return c.ControllerWithSender(now, notification.Webhook{})
}

// ControllerWithSender returns the controller wired to this control plane and a
// caller-supplied sender, so a case can observe every message and every
// channel's failure without owning a socket.
func (c *ControlPlane) ControllerWithSender(now time.Time, sender notification.Sender) notification.Controller {
	return notification.Controller{
		Subscriptions: c,
		Channels:      c,
		Events:        c,
		States:        c,
		Secrets:       c,
		Records:       c,
		Sender:        sender,
		Now:           func() time.Time { return now },
	}
}

// AddEvent adds one event to the run kernel's recent event stream.
func (c *ControlPlane) AddEvent(event notification.Event) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if event.UID == "" && event.Name != "" {
		event.UID = "event-uid:" + event.Name
	}
	if event.SourceUID == "" && event.Source.Name != "" {
		event.SourceUID = "source-uid:" + event.Source.Name
	}
	c.events = append(c.events, event)
}

// AddChannel configures one channel. An empty credential declares a channel
// without one, which is what a delivery records as a failure (NOTIFY-C-4).
func (c *ControlPlane) AddChannel(name string, spec notification.ChannelSpec, credential string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	channel := notification.ProjectChannel(name, spec, credential != "")
	channel.UID = "channel-uid:" + name
	c.channels[name] = channel
	if credential == "" {
		delete(c.secrets, name)
		return
	}
	c.secrets[name] = credential
}

// AddLegacyChannel stores a retained spec.kind/spec.endpoint channel; it is
// readable and is never delivered (NOTIFY-C-1, ADR-001).
func (c *ControlPlane) AddLegacyChannel(name, kind, endpoint, credential string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	channel := notification.ProjectLegacyChannel(name, kind, endpoint, credential != "")
	channel.UID = "channel-uid:" + name
	c.channels[name] = channel
	if credential == "" {
		delete(c.secrets, name)
		return
	}
	c.secrets[name] = credential
}

// AddSubscription establishes one subscription.
func (c *ControlPlane) AddSubscription(name string, spec notification.SubscriptionSpec, createdAt time.Time) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.subscriptions[name] = notification.SubscriptionState{
		Name: name, UID: "subscription-uid:" + name, Spec: spec, CreatedAt: createdAt,
	}
}

// RemoveSubscription deletes one subscription; a deleted subscription owes no
// further delivery (NOTIFY-C-2).
func (c *ControlPlane) RemoveSubscription(name string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	delete(c.subscriptions, name)
}

// SubscriptionExists reports whether one subscription is still established
// (NOTIFY-C-6).
func (c *ControlPlane) SubscriptionExists(_ context.Context, name string) (bool, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	_, found := c.subscriptions[name]
	return found, nil
}

// AddSource stores one source object and the visibility its records are read
// under (KOSD-C-59, KOSD-C-64).
func (c *ControlPlane) AddSource(ref notification.ObjectRef, source notification.Source) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.sources[ref] = notification.Source{
		Members:     append([]string(nil), source.Members...),
		AllowGuests: source.AllowGuests,
		Owner:       source.Owner,
	}
}

// RemoveSource deletes one source object. Nothing the product stores holds it
// alive, so the delete succeeds while its delivery records remain
// (NOTIFY-C-6).
func (c *ControlPlane) RemoveSource(ref notification.ObjectRef) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if _, found := c.sources[ref]; !found {
		return fmt.Errorf("source %s is not stored", ref)
	}
	delete(c.sources, ref)
	return nil
}

// Source reads one source object and its visibility (KOSD-C-59, KOSD-C-64).
func (c *ControlPlane) Source(_ context.Context, ref notification.ObjectRef) (notification.Source, bool, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	source, found := c.sources[ref]
	return source, found, nil
}

// SetObjectState records the observed state of one source object.
func (c *ControlPlane) SetObjectState(ref notification.ObjectRef, conditions []notification.Condition) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.states[ref] = notification.ObjectState{
		Ref: ref, UID: "source-uid:" + ref.Name,
		Conditions: append([]notification.Condition(nil), conditions...),
	}
}

// StoredRecords returns the delivery records the controller wrote, oldest
// first.
func (c *ControlPlane) StoredRecords() []notification.Record {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	records := make([]notification.Record, 0, len(c.records))
	for _, record := range c.records {
		records = append(records, copyRecord(record))
	}
	return records
}

// Subscriptions lists the established subscriptions by name.
func (c *ControlPlane) Subscriptions(context.Context) ([]notification.SubscriptionState, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	subscriptions := make([]notification.SubscriptionState, 0, len(c.subscriptions))
	for _, subscription := range c.subscriptions {
		subscriptions = append(subscriptions, subscription)
	}
	sort.Slice(subscriptions, func(left, right int) bool { return subscriptions[left].Name < subscriptions[right].Name })
	return subscriptions, nil
}

// Channel reads one configured channel.
func (c *ControlPlane) Channel(_ context.Context, name string) (notification.Channel, bool, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	channel, found := c.channels[name]
	return channel, found, nil
}

// ChannelByUID reads one configured channel by its immutable UID.
func (c *ControlPlane) ChannelByUID(_ context.Context, uid string) (notification.Channel, bool, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for _, channel := range c.channels {
		if channel.UID == uid {
			return channel, true, nil
		}
	}
	return notification.Channel{}, false, nil
}

// RecentEvents returns the run kernel's recent events for the namespaces the
// round named, the way a per-namespace read authorization serves them
// (KOSD-C-118).
func (c *ControlPlane) RecentEvents(_ context.Context, namespaces []string) ([]notification.Event, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	events := []notification.Event{}
	for _, event := range c.events {
		if slices.Contains(namespaces, event.Source.Namespace) {
			events = append(events, event)
		}
	}
	return events, nil
}

// ObjectState reads one source object's observed state.
func (c *ControlPlane) ObjectState(_ context.Context, ref notification.ObjectRef) (notification.ObjectState, bool, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	state, found := c.states[ref]
	return state, found, nil
}

// Secret reads one channel's registered secret.
func (c *ControlPlane) Secret(_ context.Context, channel string) (string, bool, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	secret, found := c.secrets[channel]
	return secret, found, nil
}

// Records lists the delivery records of one target.
func (c *ControlPlane) Records(_ context.Context, query notification.RecordQuery) ([]notification.Record, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	records := []notification.Record{}
	for _, record := range c.records {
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
	return records, nil
}

// RecordsOf lists every stored record of one source, oldest first
// (NOTIFY-C-6).
func (c *ControlPlane) RecordsOf(_ context.Context, source notification.ObjectRef) ([]notification.Record, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	records := []notification.Record{}
	for _, record := range c.records {
		if record.Spec.Source != source {
			continue
		}
		records = append(records, copyRecord(record))
	}
	return records, nil
}

// CreateRecord stores one attempt's record, refusing a name that is already
// stored (NOTIFY-C-2) and refusing any write to a class that is not served
// (KOSD-C-19).
func (c *ControlPlane) CreateRecord(_ context.Context, record notification.Record) (notification.Record, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.Served != nil && !c.Served(notification.KindDeliveryRecord) {
		return record, fmt.Errorf("%s is not served: its component is disabled or uninstalled", notification.KindDeliveryRecord)
	}
	for _, stored := range c.records {
		if stored.Name == record.Name {
			return record, notification.ErrRecordExists
		}
	}
	c.recordVersion++
	record.ResourceVersion = strconv.FormatUint(c.recordVersion, 10)
	record.Annotations = cloneStrings(record.Annotations)
	c.records = append(c.records, record)
	return copyRecord(record), nil
}

// UpdateRecord completes an attempt record already stored by CreateRecord
// before the send (NOTIFY-C-2, NOTIFY-C-3).
func (c *ControlPlane) UpdateRecord(_ context.Context, record notification.Record) (notification.Record, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for index := range c.records {
		if c.records[index].Name == record.Name {
			if record.ResourceVersion == "" || record.ResourceVersion != c.records[index].ResourceVersion {
				return record, notification.ErrRecordConflict
			}
			c.recordVersion++
			record.ResourceVersion = strconv.FormatUint(c.recordVersion, 10)
			record.Annotations = cloneStrings(record.Annotations)
			c.records[index] = record
			return copyRecord(record), nil
		}
	}
	return record, fmt.Errorf("delivery record %s is not stored", record.Name)
}

func cloneStrings(values map[string]string) map[string]string {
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
	record.Annotations = cloneStrings(record.Annotations)
	return record
}
