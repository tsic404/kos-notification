package notification

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
)

// DefaultMaxAttempts is the default bound on one delivery: the first attempt
// and two retries. The bound is what makes a failed delivery terminal instead
// of endless (NOTIFY-C-4).
const DefaultMaxAttempts = 3

// EventWindow is the one-hour age bound NOTIFY-C-2 and KOSD-C-79 fix: an event
// is eligible only while 0 <= now - creationTimestamp < EventWindow.
const EventWindow = time.Hour

// Stable reasons the delivery path itself writes (NOTIFY-C-4, NOTIFY-C-12).
const (
	// ReasonChannelCredentialMissing is the credential contract's 422 code
	// when the channel has no configured credential.
	ReasonChannelCredentialMissing = "channel_credential_missing"
	// ReasonAttemptInterrupted is written for a persisted Pending record that
	// a restarted controller found unfinished; the attempt is retried under a
	// fresh attempt UID.
	ReasonAttemptInterrupted = "delivery_attempt_interrupted"
)

// CredentialGrant is one attempt's send authorization: the secret and the
// moment it stops being usable (NOTIFY-C-11). Destination is the destination
// the grant was issued for.
type CredentialGrant struct {
	// Secret is the credential value the sender uses for this attempt only.
	Secret string
	// Destination is the approved destination the grant was issued for.
	Destination string
	// ExpiresAt is when the grant stops being usable; the zero time means the
	// source does not bound the grant.
	ExpiresAt time.Time
}

// GrantSource is a SecretSource that also reports the grant's expiry and
// approved destination, so the sender can refuse an expired grant before it
// sends (NOTIFY-C-11).
type GrantSource interface {
	// Grant returns one attempt's send authorization. ok is false when no
	// credential is registered.
	Grant(ctx context.Context, channel Channel) (grant CredentialGrant, ok bool, err error)
}

// GrantSender sends one message under one credential grant instead of taking
// the secret alone (NOTIFY-C-11).
type GrantSender interface {
	SendGrant(ctx context.Context, channel Channel, grant CredentialGrant, message Message) error
}

// ReasonError is a failure whose record reason is a stable code rather than
// the whole error text (NOTIFY-C-12).
type ReasonError interface {
	error
	Reason() string
}

// Controller delivers matched events and state changes to the subscribed
// channels and records every attempt. It owns no state beside the records it
// writes (NOTIFY-C-3): the record set is what a repeated round reads to decide
// whether a delivery is already done and which channels a trigger froze.
type Controller struct {
	// Subscriptions reads the established subscriptions.
	Subscriptions SubscriptionReader
	// Channels reads one target channel.
	Channels ChannelReader
	// Events reads the run kernel's recent events.
	Events EventSource
	// States reads the observed state of a source object.
	States ObjectStateReader
	// Secrets reads one channel's registered secret for an attempt.
	Secrets SecretSource
	// Records reads and writes the delivery records.
	Records RecordStore
	// Sender posts one message to one channel.
	Sender Sender
	// MaxAttempts bounds one delivery; values below one use
	// DefaultMaxAttempts.
	MaxAttempts int
	// Now supplies the round clock; defaults to time.Now.
	Now func() time.Time
	// NewAttemptUID supplies each attempt's identity; defaults to a random one.
	NewAttemptUID func() string
	// Log records a failed attempt without the credential; nil discards it.
	Log *slog.Logger
}

// Report is what one delivery round produced. A round makes at most one attempt
// per channel of one trigger, so a retry is the next round's work (KOSD-C-06).
type Report struct {
	// Attempts counts the attempts this round made and recorded.
	Attempts int
	// Delivered counts the attempts a channel accepted.
	Delivered int
	// Failed counts the attempts a channel refused or could not receive.
	Failed int
	// Terminal counts the deliveries whose last attempt reached the bound.
	Terminal int
	// Settled counts the deliveries this round left alone: already delivered or
	// out of attempts.
	Settled int
	// Problems lists the deliveries this round could not make, such as a
	// subscription naming a channel that is not configured.
	Problems []string
}

// Sync runs one delivery round: it reads the established subscriptions, the
// window's events and the source objects' observed states, and advances every
// matched delivery by at most one attempt. A channel's failure stays that
// channel's record, so the other channels of the subscription and the other
// subscriptions continue (NOTIFY-C-4).
func (c *Controller) Sync(ctx context.Context) (Report, error) {
	report := Report{}
	if err := c.validate(); err != nil {
		return report, err
	}
	subscriptions, err := c.Subscriptions.Subscriptions(ctx)
	if err != nil {
		return report, fmt.Errorf("list the subscriptions: %w", err)
	}
	events, err := c.Events.RecentEvents(ctx, eventNamespaces(subscriptions))
	if err != nil {
		// Accepted triggers are recovered from their records and state triggers
		// read object state, so the event read failure must not stall them.
		// The round still reports the failure so the caller can retry later.
		report.Problems = append(report.Problems,
			fmt.Sprintf("读取最近事件失败：%v", err))
		for _, subscription := range subscriptions {
			c.syncSubscription(ctx, subscription, nil, &report)
		}
		return report, fmt.Errorf("read the recent events: %w", err)
	}
	for _, subscription := range subscriptions {
		c.syncSubscription(ctx, subscription, events, &report)
	}
	return report, nil
}

// eventNamespaces collects the namespaces the round must read the event window
// from: the namespaces the subscribed sources live in. The backend's read
// grant is per approved namespace and never cluster-wide, so the round asks
// for these and for nothing else (KOSD-C-118).
func eventNamespaces(subscriptions []SubscriptionState) []string {
	seen := make(map[string]bool, len(subscriptions))
	namespaces := make([]string, 0, len(subscriptions))
	for _, subscription := range subscriptions {
		namespace := subscription.Spec.Source.Namespace
		if namespace == "" || seen[namespace] {
			continue
		}
		seen[namespace] = true
		namespaces = append(namespaces, namespace)
	}
	slices.Sort(namespaces)
	return namespaces
}

// validate reports a controller that cannot run a round.
func (c *Controller) validate() error {
	switch {
	case c.Subscriptions == nil:
		return errors.New("notification: the delivery controller has no subscription reader")
	case c.Channels == nil:
		return errors.New("notification: the delivery controller has no channel reader")
	case c.Events == nil:
		return errors.New("notification: the delivery controller has no event reader")
	case c.States == nil:
		return errors.New("notification: the delivery controller has no object state reader")
	case c.Secrets == nil:
		return errors.New("notification: the delivery controller has no credential reader")
	case c.Records == nil:
		return errors.New("notification: the delivery controller has no record store")
	case c.Sender == nil:
		return errors.New("notification: the delivery controller has no sender")
	}
	return nil
}

// syncSubscription advances every delivery one subscription owes. Its channels
// are independent: a channel this round cannot read is reported and the others
// continue (NOTIFY-C-4).
func (c *Controller) syncSubscription(ctx context.Context, subscription SubscriptionState, events []Event, report *Report) {
	if subscription.UID == "" {
		report.Problems = append(report.Problems,
			fmt.Sprintf("订阅 %s 没有 UID，无法建立稳定触发键", subscription.Name))
		return
	}
	current, unreadable := c.targetChannels(ctx, subscription, report)
	handled := make(map[string]bool, len(events))
	seenEvents := make(map[string]bool, len(events))
	for _, event := range events {
		if seenEvents[event.UID] {
			continue
		}
		// Each event is judged against the clock as it is read, never a time
		// sampled once for the whole round (NOTIFY-C-2).
		if !eventMatchesSubscription(subscription, event, c.now()) {
			continue
		}
		seenEvents[event.UID] = true
		if triggerUID, ok := c.syncEvent(ctx, subscription, event, current, unreadable, report); ok {
			handled[triggerUID] = true
		}
	}
	// Accepted event triggers are recovered from their own records, so a
	// restart still finishes the frozen snapshot after the event aged out,
	// disappeared, or the subscription's targets changed (NOTIFY-C-2).
	c.recoverEventTriggers(ctx, subscription, handled, report)
	if subscription.CreatedAt.IsZero() {
		// Without the moment the subscription was established nothing can be
		// shown to have happened after it, so nothing is delivered rather than
		// backfilled (NOTIFY-C-2).
		report.Problems = append(report.Problems,
			fmt.Sprintf("订阅 %s 没有建立时间，事件与状态变化不投递", subscription.Name))
		return
	}
	if trigger, ok := c.stateTrigger(ctx, subscription, report); ok {
		c.syncState(ctx, subscription, trigger, current, unreadable, report)
	}
}

// targetChannels resolves the subscription's target channel names into
// deliverable channels. A missing or legacy channel is reported and skipped:
// the old spec.kind/spec.endpoint shape stays readable and is never sent to
// (NOTIFY-C-1, ADR-001). The second result names channels whose read failed
// transiently, so a caller does not freeze a partial target set as if the
// missing targets did not exist.
func (c *Controller) targetChannels(ctx context.Context, subscription SubscriptionState, report *Report) ([]Channel, []string) {
	channels := make([]Channel, 0, len(subscription.Spec.Channels))
	seen := make(map[string]bool, len(subscription.Spec.Channels))
	unreadable := []string{}
	for _, name := range subscription.Spec.Channels {
		channel, found, err := c.Channels.Channel(ctx, name)
		if err != nil {
			report.Problems = append(report.Problems,
				fmt.Sprintf("读取渠道 %s 失败：%v", name, err))
			unreadable = append(unreadable, name)
			continue
		}
		if !found {
			report.Problems = append(report.Problems,
				fmt.Sprintf("订阅 %s 引用的渠道 %s 不存在", subscription.Name, name))
			continue
		}
		if !channel.Deliverable() {
			report.Problems = append(report.Problems,
				fmt.Sprintf("渠道 %s 不符合当前 webhook 契约，不投递", name))
			continue
		}
		if seen[channel.UID] {
			continue
		}
		seen[channel.UID] = true
		channels = append(channels, channel)
	}
	return channels, unreadable
}

// eventMatchesSubscription applies NOTIFY-C-2's match, baseline and window:
// the event's creationTimestamp must be at or after the subscription's
// creation, the age must satisfy 0 <= age < 1h, the source and reason must
// match, and both the event and its source must carry the UIDs the trigger
// key and record need.
func eventMatchesSubscription(subscription SubscriptionState, event Event, now time.Time) bool {
	if event.UID == "" || event.SourceUID == "" || event.CreationTimestamp.IsZero() {
		return false
	}
	if subscription.CreatedAt.IsZero() || event.CreationTimestamp.Before(subscription.CreatedAt) {
		return false
	}
	age := now.Sub(event.CreationTimestamp)
	if age < 0 || age >= EventWindow {
		return false
	}
	if !matchesSource(subscription.Spec.Source, event.Source) {
		return false
	}
	return matchesReason(subscription.Spec.Reasons, event.Reason)
}

// syncEvent accepts one matching event once per (sourceEventUID,
// subscriptionUID) and advances its frozen channel set (NOTIFY-C-2). It reports
// the trigger it handled so the recovery scan does not run it twice.
func (c *Controller) syncEvent(ctx context.Context, subscription SubscriptionState, event Event, current []Channel, unreadable []string, report *Report) (string, bool) {
	triggerUID := eventTriggerUID(event.UID, subscription.UID)
	accepted, err := c.Records.Records(ctx, RecordQuery{
		SourceEventUID: event.UID, SubscriptionUID: subscription.UID,
	})
	if err != nil {
		report.Problems = append(report.Problems,
			fmt.Sprintf("读取事件 %s 的受理记录失败：%v", event.UID, err))
		return "", false
	}
	if len(accepted) > 0 {
		trigger, ok := eventTriggerFromRecords(subscription, accepted)
		if !ok {
			report.Problems = append(report.Problems,
				fmt.Sprintf("事件 %s 的受理记录缺少触发身份", event.UID))
			return "", false
		}
		targets := normalizedUIDs(trigger.TriggerChannelUIDs)
		if len(targets) == 0 {
			report.Problems = append(report.Problems,
				fmt.Sprintf("事件 %s 的受理记录缺少目标快照", event.UID))
			return trigger.TriggerUID, true
		}
		scan := c.snapshotChannels(ctx, trigger.TriggerChannelUIDs, accepted, report)
		c.runTrigger(ctx, triggerRun{
			trigger:      trigger,
			targets:      targets,
			scan:         scan,
			groupRecords: accepted,
		}, report)
		return trigger.TriggerUID, true
	}
	if len(current) == 0 {
		// No target channel means no delivery attempt, record or acceptance
		// marker (NOTIFY-C-2).
		return "", false
	}
	if len(unreadable) > 0 {
		// A target channel could not be read this round, so accepting now
		// would freeze a truncated snapshot as the complete target set.
		return "", false
	}
	snapshot := triggerChannelUIDs(current)
	if len(snapshot) == 0 {
		return "", false
	}
	trigger := Trigger{
		Kind:               TriggerKindEvent,
		TriggerUID:         triggerUID,
		SourceEventUID:     event.UID,
		TriggerChannelUIDs: snapshot,
		Subscription:       subscription.Name,
		SubscriptionUID:    subscription.UID,
		Source:             event.Source,
		SourceUID:          event.SourceUID,
		Reason:             event.Reason,
		At:                 event.CreationTimestamp,
	}
	c.runTrigger(ctx, triggerRun{
		trigger:      trigger,
		targets:      snapshot,
		scan:         resolvedScan(current),
		acceptWindow: true,
	}, report)
	return triggerUID, true
}

// eventTriggerFromRecords rebuilds one accepted event trigger from its stored
// records, so recovery does not depend on the event still existing (NOTIFY-C-2).
func eventTriggerFromRecords(subscription SubscriptionState, records []Record) (Trigger, bool) {
	for _, record := range records {
		spec := record.Spec
		if spec.TriggerUID == "" || spec.SourceEventUID == "" {
			continue
		}
		return Trigger{
			Kind:               TriggerKindEvent,
			TriggerUID:         spec.TriggerUID,
			SourceEventUID:     spec.SourceEventUID,
			TriggerChannelUIDs: append([]string(nil), spec.TriggerChannelUIDs...),
			Subscription:       subscription.Name,
			SubscriptionUID:    subscription.UID,
			Source:             spec.Source,
			SourceUID:          spec.SourceUID,
			At:                 spec.At,
		}, true
	}
	return Trigger{}, false
}

// recoverEventTriggers resumes every accepted event trigger of one
// subscription from its stored records, including retries and missing snapshot
// records, whether or not the event is still readable or inside the window.
// The frozen snapshot alone decides the targets, so a channel removed from the
// subscription still finishes and a channel added later never joins
// (NOTIFY-C-2).
func (c *Controller) recoverEventTriggers(ctx context.Context, subscription SubscriptionState, handled map[string]bool, report *Report) {
	records, err := c.Records.Records(ctx, RecordQuery{SubscriptionUID: subscription.UID})
	if err != nil {
		report.Problems = append(report.Problems,
			fmt.Sprintf("读取订阅 %s 的事件触发记录失败：%v", subscription.Name, err))
		return
	}
	groups := make(map[string][]Record)
	order := make([]string, 0)
	for _, record := range records {
		spec := record.Spec
		if spec.TriggerUID == "" || spec.SourceEventUID == "" || handled[spec.TriggerUID] {
			continue
		}
		if _, seen := groups[spec.TriggerUID]; !seen {
			order = append(order, spec.TriggerUID)
		}
		groups[spec.TriggerUID] = append(groups[spec.TriggerUID], record)
	}
	slices.Sort(order)
	for _, triggerUID := range order {
		trigger, ok := eventTriggerFromRecords(subscription, groups[triggerUID])
		if !ok {
			continue
		}
		targets := normalizedUIDs(trigger.TriggerChannelUIDs)
		if len(targets) == 0 {
			report.Problems = append(report.Problems,
				fmt.Sprintf("事件触发 %s 的受理记录缺少目标快照", triggerUID))
			continue
		}
		scan := c.snapshotChannels(ctx, trigger.TriggerChannelUIDs, groups[triggerUID], report)
		c.runTrigger(ctx, triggerRun{
			trigger:      trigger,
			targets:      targets,
			scan:         scan,
			groupRecords: groups[triggerUID],
		}, report)
	}
}

// snapshotScan is the channel lookup result of one frozen target set. Only a
// confirmed deletion can be skipped from the first-send barrier; an unreadable
// or undeliverable channel with no confirmed first record holds up the group
// (NOTIFY-C-2).
type snapshotScan struct {
	channels map[string]Channel
	states   map[string]snapshotChannelState
}

// resolvedScan is the accepted target set of a fresh trigger: every target
// channel was already read and validated before acceptance.
func resolvedScan(channels []Channel) snapshotScan {
	scan := snapshotScan{
		channels: make(map[string]Channel, len(channels)),
		states:   make(map[string]snapshotChannelState, len(channels)),
	}
	for _, channel := range channels {
		if channel.UID == "" {
			continue
		}
		if _, exists := scan.channels[channel.UID]; exists {
			continue
		}
		scan.channels[channel.UID] = channel
		scan.states[channel.UID] = snapshotChannelResolved
	}
	return scan
}

// snapshotChannels resolves the frozen target channel UIDs of an accepted
// event. Channels added after acceptance are not in the snapshot and never
// join the trigger (NOTIFY-C-2). A channel the subscription no longer names
// resolves by UID, falling back to the channel name stored in the snapshot's
// own records.
func (c *Controller) snapshotChannels(ctx context.Context, snapshot []string, accepted []Record, report *Report) snapshotScan {
	names := make(map[string]string, len(accepted))
	for _, record := range accepted {
		if record.Spec.ChannelUID != "" && record.Spec.Channel != "" {
			names[record.Spec.ChannelUID] = record.Spec.Channel
		}
	}
	byUID, hasByUID := c.Channels.(ChannelUIDReader)
	scan := snapshotScan{
		channels: make(map[string]Channel, len(snapshot)),
		states:   make(map[string]snapshotChannelState, len(snapshot)),
	}
	for _, uid := range normalizedUIDs(snapshot) {
		channel, state := c.snapshotChannel(ctx, uid, names[uid], byUID, hasByUID, report)
		scan.states[uid] = state
		if state == snapshotChannelResolved {
			scan.channels[uid] = channel
		}
	}
	return scan
}

type snapshotChannelState int

const (
	snapshotChannelUnreadable snapshotChannelState = iota
	snapshotChannelDeleted
	snapshotChannelUndeliverable
	snapshotChannelResolved
)

// snapshotChannel resolves one UID of a frozen snapshot. When the reader
// supports UID lookup, a missing UID is a confirmed deletion and no name
// fallback may substitute another object. Without UID lookup it falls back to
// the channel name stored in the snapshot's records only when that channel
// still carries the same UID; a read error or same-name mismatch stays
// unreadable instead of being treated as a deletion. An existing channel whose
// current configuration is undeliverable is not a deletion and remains subject
// to the first-send barrier until it has a confirmed first record.
func (c *Controller) snapshotChannel(ctx context.Context, uid, name string, byUID ChannelUIDReader, hasByUID bool, report *Report) (Channel, snapshotChannelState) {
	if hasByUID {
		channel, found, err := byUID.ChannelByUID(ctx, uid)
		if err != nil {
			report.Problems = append(report.Problems,
				fmt.Sprintf("读取快照渠道 %s 失败：%v", uid, err))
			return Channel{}, snapshotChannelUnreadable
		}
		if !found {
			report.Problems = append(report.Problems,
				fmt.Sprintf("触发快照里的渠道 %s 已删除", uid))
			return Channel{}, snapshotChannelDeleted
		}
		if channel.UID != uid {
			report.Problems = append(report.Problems,
				fmt.Sprintf("触发快照里的渠道 %s 无法确认", uid))
			return Channel{}, snapshotChannelUnreadable
		}
		if !channel.Deliverable() {
			report.Problems = append(report.Problems,
				fmt.Sprintf("触发快照里的渠道 %s 不符合当前 webhook 契约，不投递", uid))
			return Channel{}, snapshotChannelUndeliverable
		}
		return channel, snapshotChannelResolved
	}
	if name == "" {
		report.Problems = append(report.Problems,
			fmt.Sprintf("触发快照里的渠道 %s 缺少名称，无法确认", uid))
		return Channel{}, snapshotChannelUnreadable
	}
	channel, found, err := c.Channels.Channel(ctx, name)
	if err != nil {
		report.Problems = append(report.Problems,
			fmt.Sprintf("读取快照渠道 %s 失败：%v", name, err))
		return Channel{}, snapshotChannelUnreadable
	}
	if !found {
		report.Problems = append(report.Problems,
			fmt.Sprintf("触发快照里的渠道 %s 无法确认是否已删除", uid))
		return Channel{}, snapshotChannelUnreadable
	}
	if channel.UID != uid {
		report.Problems = append(report.Problems,
			fmt.Sprintf("触发快照里的渠道 %s 已被同名不同 UID 的渠道替换，不替换原目标", uid))
		return Channel{}, snapshotChannelUnreadable
	}
	if !channel.Deliverable() {
		report.Problems = append(report.Problems,
			fmt.Sprintf("触发快照里的渠道 %s 不符合当前 webhook 契约，不投递", name))
		return Channel{}, snapshotChannelUndeliverable
	}
	return channel, snapshotChannelResolved
}

// stateTrigger returns the delivery one observed state transition owes, if
// any. The state as a whole is the trigger: a condition that appears, changes
// value or transitions back produces a new digest, while the same observed
// state replayed produces the same one (NOTIFY-C-2).
func (c *Controller) stateTrigger(ctx context.Context, subscription SubscriptionState, report *Report) (Trigger, bool) {
	source := normalSource(subscription.Spec.Source)
	state, found, err := c.States.ObjectState(ctx, source)
	if err != nil {
		report.Problems = append(report.Problems,
			fmt.Sprintf("读取订阅 %s 的来源对象状态失败：%v", subscription.Name, err))
		return Trigger{}, false
	}
	if !found || normalSource(state.Ref) != source || len(state.Conditions) == 0 {
		return Trigger{}, false
	}
	if state.UID == "" {
		report.Problems = append(report.Problems,
			fmt.Sprintf("来源对象 %s 没有 UID，无法记录投递", source))
		return Trigger{}, false
	}
	key, newest, ok := conditionKey(state.Conditions)
	if !ok || subscription.CreatedAt.IsZero() || newest.Before(subscription.CreatedAt) {
		return Trigger{}, false
	}
	return Trigger{
		Kind:            TriggerKindState,
		TriggerUID:      stateTriggerUID(subscription.UID, state.UID, key),
		Subscription:    subscription.Name,
		SubscriptionUID: subscription.UID,
		Source:          state.Ref,
		SourceUID:       state.UID,
		Key:             key,
		At:              newest,
	}, true
}

// syncState advances one state trigger. Before acceptance it targets the
// subscription's current channels; once accepted, only the target set frozen
// in the records' internal annotation continues, so a later subscription
// change never adds or replaces targets (NOTIFY-C-2, NOTIFY-C-3).
func (c *Controller) syncState(ctx context.Context, subscription SubscriptionState, trigger Trigger, current []Channel, unreadable []string, report *Report) {
	accepted, err := c.Records.Records(ctx, RecordQuery{TriggerUID: trigger.TriggerUID})
	if err != nil {
		report.Problems = append(report.Problems,
			fmt.Sprintf("读取状态触发 %s 的记录失败：%v", trigger.TriggerUID, err))
		return
	}
	if len(accepted) == 0 {
		if len(unreadable) > 0 || len(current) == 0 {
			return
		}
		targets := triggerChannelUIDs(current)
		if len(targets) == 0 {
			return
		}
		c.runTrigger(ctx, triggerRun{
			trigger: trigger,
			targets: targets,
			scan:    resolvedScan(current),
		}, report)
		return
	}
	targets, ok := stateTargetChannelUIDs(accepted)
	if !ok {
		report.Problems = append(report.Problems,
			fmt.Sprintf("状态触发 %s 的持久目标集合缺失或无效", trigger.TriggerUID))
		return
	}
	scan := c.snapshotChannels(ctx, targets, accepted, report)
	c.runTrigger(ctx, triggerRun{
		trigger:      trigger,
		targets:      targets,
		scan:         scan,
		groupRecords: accepted,
	}, report)
}

// stateTargetChannelUIDs reads the frozen target set persisted in the
// controller-internal annotation of a state trigger's records. Recovery never
// derives this set from the current subscription or from whichever channels
// happen to have been recorded (NOTIFY-C-2).
func stateTargetChannelUIDs(records []Record) ([]string, bool) {
	for _, record := range records {
		raw, ok := record.Annotations[RecordTargetChannelUIDsAnnotation]
		if !ok || raw == "" {
			continue
		}
		var decoded []string
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
			return nil, false
		}
		targets := normalizedUIDs(decoded)
		if len(targets) == 0 {
			return nil, false
		}
		return targets, true
	}
	return nil, false
}

// triggerRun is what one round knows about one trigger: the frozen target set
// it must have durable first records for and the channels resolved for those
// UIDs.
type triggerRun struct {
	trigger      Trigger
	targets      []string
	scan         snapshotScan
	groupRecords []Record
	acceptWindow bool
}

// runTrigger advances each channel of one trigger by at most one attempt. It
// reads the frozen target set only through UIDs, persists every missing first
// record before the first send, and treats an unconfirmed first record as a
// barrier: one unreadable target blocks all sends until it can be confirmed or
// confirmed deleted. Records from the trigger/event group query are confirmed
// barrier evidence, so a later single-channel read failure cannot erase them
// (NOTIFY-C-2). Before any attempt may request a credential, its prepared
// record is conditionally changed to started; a conflict or unknown write
// result leaves the attempt unsent for this round. A started or unmarked
// legacy Pending record may already have sent, so it is closed as interrupted
// and never reused (NOTIFY-C-3).
func (c *Controller) runTrigger(ctx context.Context, run triggerRun, report *Report) {
	trigger := run.trigger
	targets := normalizedUIDs(run.targets)
	if len(targets) == 0 {
		return
	}
	type observation struct {
		channel        Channel
		state          snapshotChannelState
		records        []Record
		barrierRecords []Record
		readErr        bool
		createFailed   bool
	}
	targetSet := make(map[string]bool, len(targets))
	for _, uid := range targets {
		targetSet[uid] = true
	}
	groupByUID := make(map[string][]Record, len(targets))
	for _, record := range run.groupRecords {
		if targetSet[record.Spec.ChannelUID] {
			groupByUID[record.Spec.ChannelUID] = append(groupByUID[record.Spec.ChannelUID], record)
		}
	}
	observations := make(map[string]*observation, len(targets))
	for _, uid := range targets {
		observations[uid] = &observation{
			channel:        run.scan.channels[uid],
			state:          run.scan.states[uid],
			barrierRecords: append([]Record(nil), groupByUID[uid]...),
		}
	}

	// Read each target's records independently of channel lookup: an
	// unreadable channel may still have a confirmed first record, while a
	// record read failure must never be mistaken for a missing record.
	for _, uid := range targets {
		obs := observations[uid]
		if obs.state == snapshotChannelDeleted {
			continue
		}
		records, err := c.Records.Records(ctx, RecordQuery{
			TriggerUID: trigger.TriggerUID, ChannelUID: uid,
		})
		if err != nil {
			obs.readErr = true
			report.Problems = append(report.Problems,
				fmt.Sprintf("读取触发 %s 在渠道 %s 的记录失败：%v", trigger.TriggerUID, uid, err))
			continue
		}
		obs.records = records
		obs.barrierRecords = mergeRecordsByName(obs.barrierRecords, records)
	}

	// The acceptance window is judged right before the first record is
	// written, after the read phase, so an event that crossed the boundary
	// while the round worked leaves no acceptance marker.
	if run.acceptWindow && c.eventWindowClosed(trigger) {
		return
	}

	barrierStarted := false
	allFirstRecords := true
	nonDeleted := 0
	for _, uid := range targets {
		obs := observations[uid]
		if obs.state == snapshotChannelDeleted {
			continue
		}
		nonDeleted++
		if len(obs.barrierRecords) == 0 {
			allFirstRecords = false
			continue
		}
		if recordsProveAttemptStarted(obs.barrierRecords) {
			barrierStarted = true
		}
	}
	if nonDeleted == 0 {
		return
	}
	barrierCrossed := barrierStarted || allFirstRecords

	if !barrierCrossed {
		// A temporarily unreadable or undeliverable target without a
		// confirmed first record keeps every prepared record unchanged and
		// sends nothing this round (NOTIFY-C-2).
		for _, uid := range targets {
			obs := observations[uid]
			if obs.state == snapshotChannelDeleted {
				continue
			}
			if obs.readErr {
				return
			}
			if len(obs.barrierRecords) > 0 {
				continue
			}
			if obs.state != snapshotChannelResolved {
				return
			}
		}
		for _, uid := range targets {
			obs := observations[uid]
			if obs.state != snapshotChannelResolved || obs.readErr || len(obs.barrierRecords) > 0 {
				continue
			}
			created, ok := c.createPreparedRecord(ctx, trigger, obs.channel, 1, targets, report)
			if !ok {
				return
			}
			obs.records = append(obs.records, created)
			obs.barrierRecords = append(obs.barrierRecords, created)
		}
		for _, uid := range targets {
			obs := observations[uid]
			if obs.state == snapshotChannelDeleted {
				continue
			}
			if len(obs.barrierRecords) == 0 {
				return
			}
		}
	} else {
		// The barrier is already crossed. A readable target with a missing
		// first record can be backfilled without blocking the other channels.
		for _, uid := range targets {
			obs := observations[uid]
			if obs.state != snapshotChannelResolved || obs.readErr || len(obs.records) > 0 {
				continue
			}
			created, ok := c.createPreparedRecord(ctx, trigger, obs.channel, 1, targets, report)
			if !ok {
				obs.createFailed = true
				continue
			}
			obs.records = append(obs.records, created)
			obs.barrierRecords = append(obs.barrierRecords, created)
		}
	}

	for _, uid := range targets {
		obs := observations[uid]
		if obs.state != snapshotChannelResolved || obs.readErr || obs.createFailed {
			continue
		}
		records := append([]Record(nil), obs.records...)
		_, delivered := deliveryProgress(records)
		if delivered {
			report.Settled++
			continue
		}
		blocked := false
		for index := range records {
			if !possiblyStartedPending(records[index]) {
				continue
			}
			settled, ok := c.settleInterruptedRecord(ctx, records[index], report)
			if !ok {
				blocked = true
				break
			}
			records[index] = settled
		}
		if blocked {
			continue
		}
		maxAttempt, _ := deliveryProgress(records)
		next, hasPrepared := preparedPending(records)
		if !hasPrepared || next.Spec.Attempt != maxAttempt {
			if maxAttempt >= c.maxAttempts() {
				report.Settled++
				continue
			}
			created, ok := c.createPreparedRecord(ctx, trigger, obs.channel, maxAttempt+1, targets, report)
			if !ok {
				continue
			}
			next = created
		}
		claimed, ok := c.claimAttempt(ctx, next, report)
		if !ok {
			continue
		}
		result, reason := c.deliver(ctx, obs.channel, trigger)
		claimed.Spec.Result = result
		claimed.Spec.Reason = reason
		if _, err := c.Records.UpdateRecord(ctx, claimed); err != nil {
			report.Problems = append(report.Problems,
				fmt.Sprintf("补全投递记录 %s 失败：%v", claimed.Name, err))
		}
		report.Attempts++
		if result == ResultDelivered {
			report.Delivered++
		} else {
			report.Failed++
			if claimed.Spec.Attempt >= c.maxAttempts() {
				report.Terminal++
			}
		}
	}
}

// eventWindowClosed reports whether an event trigger's creation moment has
// left the eligibility window 0 <= age < 1h (NOTIFY-C-2).
func (c *Controller) eventWindowClosed(trigger Trigger) bool {
	if trigger.At.IsZero() {
		return false
	}
	age := c.now().Sub(trigger.At)
	return age < 0 || age >= EventWindow
}

// createPreparedRecord persists one attempt's preparation marker together with
// the complete frozen target set. The marker is not sent until this write and
// every other target's first record are durable (NOTIFY-C-2, NOTIFY-C-3).
func (c *Controller) createPreparedRecord(ctx context.Context, trigger Trigger, channel Channel, attempt int, targets []string, report *Report) (Record, bool) {
	record := c.pendingRecord(trigger, channel, attempt, targets)
	created, err := c.Records.CreateRecord(ctx, record)
	if err != nil {
		if errors.Is(err, ErrRecordExists) {
			return Record{}, false
		}
		report.Problems = append(report.Problems,
			fmt.Sprintf("写入投递记录 %s 失败：%v", record.Name, err))
		return Record{}, false
	}
	return created, true
}

// claimAttempt conditionally changes a prepared record to started. Only a
// confirmed write lets the caller request a credential or call the sender; a
// conflict or unknown result leaves the attempt unsent for this round.
func (c *Controller) claimAttempt(ctx context.Context, record Record, report *Report) (Record, bool) {
	claimed := record
	claimed.Annotations = cloneAnnotations(record.Annotations)
	claimed.Annotations[RecordAttemptPhaseAnnotation] = RecordPhaseStarted
	updated, err := c.Records.UpdateRecord(ctx, claimed)
	if err != nil {
		if errors.Is(err, ErrRecordConflict) {
			report.Problems = append(report.Problems,
				fmt.Sprintf("标记投递尝试 %s 冲突，本轮不发送：%v", record.Name, err))
		} else {
			report.Problems = append(report.Problems,
				fmt.Sprintf("标记投递尝试 %s 失败，本轮不发送：%v", record.Name, err))
		}
		return Record{}, false
	}
	return updated, true
}

// settleInterruptedRecord closes a Pending record whose send may have started.
// It counts as that attempt and is retried under a fresh attempt UID only when
// the closing write succeeds and the bound allows another attempt
// (NOTIFY-C-3, NOTIFY-C-11).
func (c *Controller) settleInterruptedRecord(ctx context.Context, record Record, report *Report) (Record, bool) {
	settled := record
	settled.Annotations = cloneAnnotations(record.Annotations)
	settled.Spec.Result = ResultFailed
	settled.Spec.Reason = ReasonAttemptInterrupted
	updated, err := c.Records.UpdateRecord(ctx, settled)
	if err != nil {
		report.Problems = append(report.Problems,
			fmt.Sprintf("收尾中断记录 %s 失败：%v", record.Name, err))
		return record, false
	}
	return updated, true
}

// possiblyStartedPending reports whether a Pending record is not explicitly
// marked prepared. A started record and a legacy unmarked Pending may already
// have sent and must never be reused as a preparation marker (NOTIFY-C-3).
func possiblyStartedPending(record Record) bool {
	return record.Spec.Result == ResultPending &&
		record.Annotations[RecordAttemptPhaseAnnotation] != RecordPhasePrepared
}

// recordsProveAttemptStarted reports whether any confirmed record proves an
// attempt may have started: a terminal result or an explicitly started Pending.
// An unmarked legacy Pending is not proof by itself; it may still be retried
// only after the complete first-record barrier or another started record has
// already crossed (NOTIFY-C-3).
func recordsProveAttemptStarted(records []Record) bool {
	for _, record := range records {
		if record.Spec.Result != "" && record.Spec.Result != ResultPending {
			return true
		}
		if record.Annotations[RecordAttemptPhaseAnnotation] == RecordPhaseStarted {
			return true
		}
	}
	return false
}

// mergeRecordsByName combines group-query records, already confirmed for the
// trigger, with the current per-channel read. A later single-channel read
// failure preserves the confirmed records, while a fresh copy of the same
// record wins for barrier judgement.
func mergeRecordsByName(confirmed, current []Record) []Record {
	merged := append([]Record(nil), confirmed...)
	index := make(map[string]int, len(merged))
	for position, record := range merged {
		index[record.Name] = position
	}
	for _, record := range current {
		if position, ok := index[record.Name]; ok {
			merged[position] = record
			continue
		}
		index[record.Name] = len(merged)
		merged = append(merged, record)
	}
	return merged
}

// preparedPending returns the highest-attempt Pending record explicitly marked
// prepared. Such a record never started an attempt, so it keeps its identity.
func preparedPending(records []Record) (Record, bool) {
	var pending Record
	found := false
	for _, record := range records {
		if record.Spec.Result != ResultPending ||
			record.Annotations[RecordAttemptPhaseAnnotation] != RecordPhasePrepared {
			continue
		}
		if !found || record.Spec.Attempt > pending.Spec.Attempt {
			pending, found = record, true
		}
	}
	return pending, found
}

// pendingRecord builds the durable record one attempt writes before the send.
func (c *Controller) pendingRecord(trigger Trigger, channel Channel, attempt int, targets []string) Record {
	frozen := normalizedUIDs(targets)
	spec := RecordSpec{
		TriggerUID:      trigger.TriggerUID,
		Channel:         channel.Name,
		ChannelUID:      channel.UID,
		Subscription:    trigger.Subscription,
		SubscriptionUID: trigger.SubscriptionUID,
		Source:          trigger.Source,
		SourceUID:       trigger.SourceUID,
		AttemptUID:      c.newAttemptUID(),
		Attempt:         attempt,
		At:              trigger.At,
		Result:          ResultPending,
	}
	if trigger.Kind == TriggerKindEvent {
		spec.SourceEventUID = trigger.SourceEventUID
		spec.TriggerChannelUIDs = append([]string(nil), frozen...)
	}
	annotations := map[string]string{
		RecordAttemptPhaseAnnotation: RecordPhasePrepared,
	}
	if trigger.Kind == TriggerKindState {
		encoded, _ := json.Marshal(frozen)
		annotations[RecordTargetChannelUIDsAnnotation] = string(encoded)
	}
	return Record{Name: trigger.recordName(channel.Name, attempt), Spec: spec, Annotations: annotations}
}

// normalizedUIDs returns the sorted, deduplicated non-empty UID set.
func normalizedUIDs(uids []string) []string {
	seen := make(map[string]bool, len(uids))
	normalized := make([]string, 0, len(uids))
	for _, uid := range uids {
		if uid == "" || seen[uid] {
			continue
		}
		seen[uid] = true
		normalized = append(normalized, uid)
	}
	slices.Sort(normalized)
	return normalized
}

// cloneAnnotations copies a record's internal annotation map before mutation.
func cloneAnnotations(annotations map[string]string) map[string]string {
	cloned := make(map[string]string, len(annotations))
	for key, value := range annotations {
		cloned[key] = value
	}
	return cloned
}

// deliveryProgress reads how far one channel's records of one trigger got:
// the highest attempt number and whether the channel already accepted a send
// (NOTIFY-C-3).
func deliveryProgress(records []Record) (attempt int, delivered bool) {
	for _, record := range records {
		if record.Spec.Attempt > attempt {
			attempt = record.Spec.Attempt
		}
		if record.Spec.Result == ResultDelivered {
			delivered = true
		}
	}
	return attempt, delivered
}

// matchesSource reports whether a subscription's source object is the object
// the trigger is about. Every part of the identity is compared, so a
// subscription names one source object (NOTIFY-C-2).
func matchesSource(wanted, got ObjectRef) bool {
	return normalSource(wanted) == normalSource(got)
}

// matchesReason applies the subscription's reason list; an empty list admits
// every reason (NOTIFY-C-2).
func matchesReason(wanted []string, reason string) bool {
	return len(wanted) == 0 || slices.Contains(wanted, reason)
}

// deliver makes one attempt and reports its result and failure reason. A
// channel without a credential and an unreachable channel are recorded
// failures, not silent drops (NOTIFY-C-4); the reason never carries the
// credential (NOTIFY-C-5). A failure that carries a stable code records the
// code alone, as the credential delivery contract requires (NOTIFY-C-12).
func (c *Controller) deliver(ctx context.Context, channel Channel, trigger Trigger) (result, reason string) {
	grant, isSet, err := c.credential(ctx, channel)
	if err != nil {
		c.logger().Warn("notification credential failed",
			"channel", channel.Name, "subscription", trigger.Subscription, "error", err)
		return ResultFailed, failureReason(err)
	}
	if !isSet {
		return ResultFailed, ReasonChannelCredentialMissing
	}
	message := Message{TriggerUID: trigger.TriggerUID, SourceUID: trigger.SourceUID}
	if sender, ok := c.Sender.(GrantSender); ok {
		err = sender.SendGrant(ctx, channel, grant, message)
	} else {
		err = c.Sender.Send(ctx, channel, grant.Secret, message)
	}
	if err != nil {
		c.logger().Warn("notification delivery failed",
			"channel", channel.Name, "subscription", trigger.Subscription, "error", err)
		return ResultFailed, failureReason(err)
	}
	return ResultDelivered, ""
}

// credential reads one attempt's send authorization. A source that also
// reports the grant's expiry is used through it; the plain SecretSource keeps
// the existing control-plane fixture behavior.
func (c *Controller) credential(ctx context.Context, channel Channel) (CredentialGrant, bool, error) {
	if source, ok := c.Secrets.(GrantSource); ok {
		return source.Grant(ctx, channel)
	}
	secret, isSet, err := c.Secrets.Secret(ctx, channel.Name)
	if err != nil {
		return CredentialGrant{}, false, fmt.Errorf("读取渠道 %s 的凭据失败：%w", channel.Name, err)
	}
	return CredentialGrant{Secret: secret}, isSet, nil
}

// failureReason reads the stable record reason a failure carries; an error
// without one keeps its readable text.
func failureReason(err error) string {
	var reasoner ReasonError
	if errors.As(err, &reasoner) {
		if code := strings.TrimSpace(reasoner.Reason()); code != "" {
			return code
		}
	}
	return err.Error()
}

// maxAttempts reads the round's attempt bound.
func (c *Controller) maxAttempts() int {
	if c.MaxAttempts > 0 {
		return c.MaxAttempts
	}
	return DefaultMaxAttempts
}

// newAttemptUID returns one fresh attempt identity.
func (c *Controller) newAttemptUID() string {
	if c.NewAttemptUID != nil {
		return c.NewAttemptUID()
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("attempt-%d", time.Now().UnixNano())
	}
	return "attempt-" + hex.EncodeToString(raw[:])
}

// now reads the round clock.
func (c *Controller) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// logger returns the controller log.
func (c *Controller) logger() *slog.Logger {
	if c.Log != nil {
		return c.Log
	}
	return slog.New(slog.DiscardHandler)
}
