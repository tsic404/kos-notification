package notification

import (
	"context"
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

// EventWindow is the event read window KOSD-C-64 fixes: an event outside the
// hour that ends at the read is not delivered.
const EventWindow = time.Hour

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
// whether a delivery is already done.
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
	// Log records a failed attempt without the credential; nil discards it.
	Log *slog.Logger
	// ActiveSince is when the current backend activation began observing the
	// kernel's events. An event last seen before it belongs to an observation
	// set this activation never held, so it is not replayed after a fault
	// (KOSD-C-79, NOTIFY-C-9). Zero leaves the bound off.
	ActiveSince time.Time
}

// Report is what one delivery round produced. A round makes at most one attempt
// per delivery, so a retry is the next round's work (KOSD-C-06).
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
	window, err := c.Events.RecentEvents(ctx, eventNamespaces(subscriptions))
	if err != nil {
		return report, fmt.Errorf("read the recent events: %w", err)
	}
	refused := make(map[string]string, len(window.Refused))
	for _, refusal := range window.Refused {
		refused[refusal.Namespace] = refusal.Reason
	}
	now := c.now()
	windowStart := now.Add(-EventWindow)
	for _, subscription := range subscriptions {
		c.syncSubscription(ctx, subscription, window.Events, refused, windowStart, now, c.ActiveSince, &report)
	}
	return report, nil
}

// Activate starts a new observation set at the controller's clock. The backend
// calls it when it becomes ready and when the kernel resumes probing after a
// gap, so changes produced while the backend was unobserved are not replayed
// (KOSD-C-79, NOTIFY-C-9).
func (c *Controller) Activate() {
	c.ActivateAt(c.now())
}

// ActivateAt advances the observation start to the kernel's dispatch boundary,
// or leaves it alone when the supplied instant is older. A restarted backend
// therefore keeps its own later readiness boundary until the kernel reports a
// newer dispatch interval (KOSD-C-79, KOSD-C-110).
func (c *Controller) ActivateAt(at time.Time) {
	if c.ActiveSince.IsZero() || at.After(c.ActiveSince) {
		c.ActiveSince = at
	}
}

// eventNamespaces collects the namespaces the round must read the event window
// from: the namespaces the subscribed sources live in. The backend's read grant
// is per approved namespace and never cluster-wide, so the round asks for these
// and for nothing else (KOSD-C-118). A cluster-scoped source names no namespace
// and its events are outside what that grant can enumerate; its state changes
// still trigger.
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
func (c *Controller) syncSubscription(ctx context.Context, subscription SubscriptionState, events []Event, refused map[string]string, window, now, activeSince time.Time, report *Report) {
	if subscription.CreatedAt.IsZero() {
		// Without the moment the subscription was established nothing can be
		// shown to have happened after it, so nothing is delivered rather than
		// backfilled (NOTIFY-C-2).
		report.Problems = append(report.Problems,
			fmt.Sprintf("订阅 %s 没有建立时间，事件与状态变化不投递", subscription.Name))
	}
	// A namespace outside the read grant is not an empty event window: the
	// refusal is reported against the subscription that names it, and the
	// subscription's deliveries continue from the source state (KOSD-C-64,
	// KOSD-C-118). The other subscriptions keep the events this round read.
	var triggers []Trigger
	if reason, denied := refused[subscription.Spec.Source.Namespace]; denied {
		report.Problems = append(report.Problems,
			fmt.Sprintf("订阅 %s 的来源命名空间 %s 未获事件读取授权，本轮不匹配事件：%s",
				subscription.Name, subscription.Spec.Source.Namespace, reason))
	} else {
		triggers = matchedEventTriggers(subscription, events, window, now, activeSince)
	}
	if trigger, ok := c.stateTrigger(ctx, subscription, report); ok {
		triggers = append(triggers, trigger)
	}
	for _, channelName := range subscription.Spec.Channels {
		channel, found, err := c.Channels.Channel(ctx, channelName)
		if err != nil {
			report.Problems = append(report.Problems,
				fmt.Sprintf("读取渠道 %s 失败：%v", channelName, err))
			continue
		}
		if !found {
			report.Problems = append(report.Problems,
				fmt.Sprintf("订阅 %s 引用的渠道 %s 不存在", subscription.Name, channelName))
			continue
		}
		for _, trigger := range triggers {
			trigger.Channel = channel.Name
			c.advance(ctx, channel, trigger, report)
		}
	}
}

// matchedEventTriggers returns the events of the window that the subscription
// matches. An event before the subscription was established is not delivered,
// so nothing is backfilled (NOTIFY-C-2); an event outside the window is not
// read at all (KOSD-C-64). An event from before this activation is marked so
// advance can tell a never-accepted event from an accepted retry (KOSD-C-79).
func matchedEventTriggers(subscription SubscriptionState, events []Event, window, now, activeSince time.Time) []Trigger {
	triggers := []Trigger{}
	for _, event := range events {
		if event.Name == "" {
			continue
		}
		if event.LastSeen.Before(window) || event.LastSeen.After(now) {
			continue
		}
		beforeActivation := !activeSince.IsZero() && event.LastSeen.Before(activeSince)
		if subscription.CreatedAt.IsZero() || event.LastSeen.Before(subscription.CreatedAt) {
			continue
		}
		if !matchesSource(subscription.Spec.Source, event.Source) {
			continue
		}
		if !matchesReason(subscription.Spec.Reasons, event.Reason) {
			continue
		}
		triggers = append(triggers, Trigger{
			Kind:             TriggerKindEvent,
			Subscription:     subscription.Name,
			Source:           event.Source,
			Key:              event.Name,
			Reason:           event.Reason,
			At:               event.LastSeen,
			BeforeActivation: beforeActivation,
		})
	}
	return triggers
}

// stateTrigger returns the delivery one observed state transition owes, if any.
// The state as a whole is the trigger: a condition that appears, changes value
// or transitions back produces a new digest, while the same observed state
// replayed produces the same one (NOTIFY-C-2).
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
	key, newest, ok := conditionKey(state.Conditions)
	if !ok {
		return Trigger{}, false
	}
	if subscription.CreatedAt.IsZero() || newest.Before(subscription.CreatedAt) {
		return Trigger{}, false
	}
	return Trigger{
		Kind:         TriggerKindState,
		Subscription: subscription.Name,
		Source:       state.Ref,
		Key:          key,
		At:           newest,
	}, true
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

// advance brings one delivery at most one attempt further. The records already
// stored decide the attempt number and the outcome, so the same trigger read
// again adds nothing: a delivered delivery is left alone, and one at the bound
// stays failed with its last reason (NOTIFY-C-3, NOTIFY-C-4).
func (c *Controller) advance(ctx context.Context, channel Channel, trigger Trigger, report *Report) {
	records, err := c.Records.Records(ctx, RecordQuery{
		Channel:      trigger.Channel,
		Subscription: trigger.Subscription,
		Source:       trigger.Source,
	})
	if err != nil {
		report.Problems = append(report.Problems,
			fmt.Sprintf("读取订阅 %s 在渠道 %s 的投递记录失败：%v", trigger.Subscription, trigger.Channel, err))
		return
	}
	attempt, delivered := deliveryProgress(trigger, records)
	if trigger.BeforeActivation && attempt == 0 && !delivered {
		// The activation never observed this event and no attempt was accepted
		// before the gap, so it is not backfilled (KOSD-C-79, NOTIFY-C-9).
		return
	}
	if delivered || attempt >= c.maxAttempts() {
		report.Settled++
		return
	}
	result, reason := c.deliver(ctx, channel, trigger)
	record := Record{
		Name: trigger.recordName(attempt + 1),
		Spec: RecordSpec{
			Channel:      trigger.Channel,
			Subscription: trigger.Subscription,
			Source:       trigger.Source,
			Attempt:      attempt + 1,
			Result:       result,
			Reason:       reason,
		},
	}
	switch err := c.Records.CreateRecord(ctx, record); {
	case errors.Is(err, ErrRecordExists):
		// The attempt was recorded by another round; it is not repeated.
		report.Settled++
	case err != nil:
		report.Problems = append(report.Problems,
			fmt.Sprintf("写入投递记录 %s 失败：%v", record.Name, err))
	default:
		report.Attempts++
		if result == ResultDelivered {
			report.Delivered++
		} else {
			report.Failed++
		}
		if record.Spec.Attempt >= c.maxAttempts() {
			report.Terminal++
		}
	}
}

// deliveryProgress reads how far one delivery got from its records: the highest
// attempt number and whether a channel already accepted it (NOTIFY-C-3).
func deliveryProgress(trigger Trigger, records []Record) (attempt int, delivered bool) {
	prefix := trigger.recordPrefix()
	for _, record := range records {
		if !strings.HasPrefix(record.Name, prefix) {
			continue
		}
		if record.Spec.Attempt > attempt {
			attempt = record.Spec.Attempt
		}
		if record.Spec.Result == ResultDelivered {
			delivered = true
		}
	}
	return attempt, delivered
}

// deliver makes one attempt and reports its result and failure reason. A
// channel without a credential and an unreachable channel are recorded
// failures, not silent drops (NOTIFY-C-4); the reason never carries the
// credential (NOTIFY-C-5). A failure that carries a stable code records the
// code alone, as the credential delivery contract requires (NOTIFY-C-12).
func (c *Controller) deliver(ctx context.Context, channel Channel, trigger Trigger) (result, reason string) {
	if channel.Kind != ChannelKindWebhook {
		return ResultFailed, fmt.Sprintf("渠道 %s 的类型 %s 没有发送实现", channel.Name, channel.Kind)
	}
	grant, isSet, err := c.credential(ctx, channel)
	if err != nil {
		c.logger().Warn("notification credential failed",
			"channel", channel.Name, "subscription", trigger.Subscription, "error", err)
		return ResultFailed, failureReason(err)
	}
	if !isSet {
		return ResultFailed, fmt.Sprintf("渠道 %s 未设置凭据", channel.Name)
	}
	message := Message{
		Subscription: trigger.Subscription,
		Channel:      trigger.Channel,
		Source:       trigger.Source,
		Kind:         trigger.Kind,
		Reason:       trigger.Reason,
		At:           trigger.At.UTC(),
	}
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
