package notification

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"sort"
	"strconv"
	"time"
)

// TriggerKind distinguishes what a delivery is about (NOTIFY-C-2).
type TriggerKind string

const (
	// TriggerKindEvent is a matched run-kernel event.
	TriggerKindEvent TriggerKind = "Event"
	// TriggerKindState is an observed state transition of the source object.
	TriggerKindState TriggerKind = "State"
)

// Trigger is one delivery the controller owes: what happened, the subscription
// that matched and the channel it targets. Its TriggerUID is stable when the
// same event or observed state is read again, so records of one delivery form
// one set and a replay adds nothing (NOTIFY-C-2, NOTIFY-C-3).
type Trigger struct {
	// Kind is the event or the state transition.
	Kind TriggerKind
	// TriggerUID identifies one accepted trigger.
	TriggerUID string
	// SourceEventUID is the event's immutable UID; empty for state triggers.
	SourceEventUID string
	// TriggerChannelUIDs is the frozen, sorted, deduplicated target channel UID
	// snapshot of an Event trigger; empty for state triggers.
	TriggerChannelUIDs []string
	// Subscription is the matching subscription's name.
	Subscription string
	// SubscriptionUID is the matching subscription's immutable UID.
	SubscriptionUID string
	// Channel is the target channel's name.
	Channel string
	// Source is the object that matched.
	Source ObjectRef
	// SourceUID is the source object's immutable UID.
	SourceUID string
	// Key identifies the observed transition of a state trigger.
	Key string
	// Reason is the event reason the message carries; a state change has none.
	Reason string
	// At is the moment the trigger happened.
	At time.Time
}

// eventTriggerUID is the SHA-256 of the two UTF-8 strings each prefixed with a
// 32-bit big-endian length (NOTIFY-C-2). It stays stable across event versions
// and controller restarts.
func eventTriggerUID(sourceEventUID, subscriptionUID string) string {
	digest := sha256.New()
	var length [4]byte
	for _, value := range []string{sourceEventUID, subscriptionUID} {
		binary.BigEndian.PutUint32(length[:], uint32(len(value)))
		digest.Write(length[:])
		digest.Write([]byte(value))
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// stateTriggerUID derives a stable UID for one observed state transition. A
// condition that transitions back later carries a new transition time and
// therefore a new UID (NOTIFY-C-3).
func stateTriggerUID(subscriptionUID, sourceUID, key string) string {
	digest := sha256.New()
	var length [4]byte
	for _, value := range []string{subscriptionUID, sourceUID, key} {
		binary.BigEndian.PutUint32(length[:], uint32(len(value)))
		digest.Write(length[:])
		digest.Write([]byte(value))
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// recordName is the name of one attempt's record for one channel. The attempt
// number is part of the name, so a replay collides instead of adding a second
// record (NOTIFY-C-3).
func (t Trigger) recordName(channel string, attempt int) string {
	sum := sha256.Sum256([]byte("delivery\x00" + t.TriggerUID + "\x00" + channel))
	return "delivery-" + hex.EncodeToString(sum[:8]) + "-" + strconv.Itoa(attempt)
}

// triggerChannelUIDs returns the sorted, deduplicated channel UIDs of a
// trigger's target set (NOTIFY-C-2).
func triggerChannelUIDs(channels []Channel) []string {
	seen := make(map[string]bool, len(channels))
	uids := make([]string, 0, len(channels))
	for _, channel := range channels {
		if channel.UID == "" || seen[channel.UID] {
			continue
		}
		seen[channel.UID] = true
		uids = append(uids, channel.UID)
	}
	sort.Strings(uids)
	return uids
}

// conditionKey digests the observed conditions and reports the newest
// transition. The transition time is part of the digest, so a replayed state
// keeps its identity while a condition that appears, changes value or
// transitions back is a new trigger (NOTIFY-C-2).
func conditionKey(conditions []Condition) (key string, newest time.Time, ok bool) {
	ordered := append([]Condition(nil), conditions...)
	sort.SliceStable(ordered, func(left, right int) bool {
		if ordered[left].Type != ordered[right].Type {
			return ordered[left].Type < ordered[right].Type
		}
		return ordered[left].Reason < ordered[right].Reason
	})
	digest := sha256.New()
	for _, condition := range ordered {
		line := condition.Type + "\x00" + condition.Status + "\x00" + condition.Reason + "\x00" +
			condition.LastTransitionTime.UTC().Format(time.RFC3339Nano) + "\x00"
		digest.Write([]byte(line))
		if condition.LastTransitionTime.After(newest) {
			newest = condition.LastTransitionTime
		}
	}
	if newest.IsZero() {
		// Without any transition time the state cannot be shown to have changed
		// after the subscription was established.
		return "", newest, false
	}
	return hex.EncodeToString(digest.Sum(nil)), newest, true
}
