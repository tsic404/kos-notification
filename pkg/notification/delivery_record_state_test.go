package notification_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

func eventFixtureWithEventSource(t *testing.T, channels []string) (*eventPlane, *sender, *notification.Controller, notification.Event) {
	t.Helper()
	base := baseTriggerTime()
	source := eventSource()
	plane := newEventPlane(base)
	for _, name := range channels {
		plane.addChannel(name, "https://"+name+".example.test/hook", "secret-"+name)
	}
	plane.addSubscription("apps", source, channels, base)
	event := notification.Event{
		UID: "event-state", ResourceVersion: "1", Name: "shop.state",
		Source: source, SourceUID: "source-uid:shop", Reason: "Failed",
		CreationTimestamp: base.Add(10 * time.Second),
	}
	plane.setEvent(event)
	plane.setNow(base.Add(20 * time.Second))
	sends := newSender()
	return plane, sends, plane.controller(sends), event
}

func stateFixture(t *testing.T, channels []string) (*eventPlane, *sender, *notification.Controller, time.Time) {
	t.Helper()
	base := baseTriggerTime()
	source := eventSource()
	plane := newEventPlane(base)
	for _, name := range channels {
		plane.addChannel(name, "https://"+name+".example.test/hook", "secret-"+name)
	}
	plane.addSubscription("apps", source, channels, base)
	transition := base.Add(time.Minute)
	plane.setState(notification.ObjectState{
		Ref: source, UID: "source-uid:shop",
		Conditions: []notification.Condition{{
			Type: "Ready", Status: "True", Reason: "Succeeded", LastTransitionTime: transition,
		}},
	})
	plane.setNow(base.Add(2 * time.Minute))
	sends := newSender()
	return plane, sends, plane.controller(sends), transition
}

func recordsForChannel(records []notification.Record, channel string) []notification.Record {
	matched := []notification.Record{}
	for _, record := range records {
		if record.Spec.Channel == channel {
			matched = append(matched, record)
		}
	}
	return matched
}

func recordAtAttempt(t *testing.T, records []notification.Record, channel string, attempt int) notification.Record {
	t.Helper()
	for _, record := range records {
		if record.Spec.Channel == channel && record.Spec.Attempt == attempt {
			return record
		}
	}
	t.Fatalf("channel %s has no attempt %d in %+v", channel, attempt, records)
	return notification.Record{}
}

func storedTargetUIDs(t *testing.T, record notification.Record) []string {
	t.Helper()
	raw, ok := record.Annotations[notification.RecordTargetChannelUIDsAnnotation]
	if !ok {
		t.Fatalf("record %s has no frozen target annotation: %+v", record.Name, record.Annotations)
	}
	var targets []string
	if err := json.Unmarshal([]byte(raw), &targets); err != nil {
		t.Fatalf("decode frozen target annotation %q: %v", raw, err)
	}
	return targets
}

func assertAttemptPhase(t *testing.T, record notification.Record, want string) {
	t.Helper()
	if got := record.Annotations[notification.RecordAttemptPhaseAnnotation]; got != want {
		t.Fatalf("record %s phase = %q, want %q", record.Name, got, want)
	}
}

// TestEventTrigger__freezes_targets_and_marks_attempts_before_sending covers
// proposal v1 ① and ③ for an Event: target read failures keep the prepared
// record unchanged for more rounds than the attempt bound; a confirmed deleted
// target lets the remaining one start; a lost result write never reuses the
// attempt; and a failed, conflicting or unknown pre-send phase write requests
// no credential and sends nothing.
func TestEventTrigger__freezes_targets_and_marks_attempts_before_sending(t *testing.T) {
	ctx := context.Background()
	triggerUID := expectedTriggerUID("event-state", "subscription-uid:apps")
	snapshot := []string{"channel-uid:c1", "channel-uid:c2"}

	assertPrepared := func(t *testing.T, plane *eventPlane, wantUID string) {
		t.Helper()
		records := plane.stored()
		if len(records) != 1 {
			t.Fatalf("prepared snapshot holds %d records, want only c1", len(records))
		}
		record := records[0]
		if record.Spec.Channel != "c1" || record.Spec.Attempt != 1 ||
			record.Spec.Result != notification.ResultPending ||
			record.Spec.TriggerUID != triggerUID ||
			!slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
			t.Fatalf("prepared record reads %+v", record)
		}
		assertAttemptPhase(t, record, notification.RecordPhasePrepared)
		if wantUID != "" && record.Spec.AttemptUID != wantUID {
			t.Fatalf("prepared attempt UID = %q, want %q", record.Spec.AttemptUID, wantUID)
		}
	}

	for _, failure := range []struct {
		name   string
		inject func(*eventPlane)
		clear  func(*eventPlane)
	}{
		{
			name: "UID lookup failure",
			inject: func(plane *eventPlane) {
				plane.failUIDFor["channel-uid:c2"] = errors.New("channel lookup unavailable")
			},
			clear: func(plane *eventPlane) { delete(plane.failUIDFor, "channel-uid:c2") },
		},
		{
			name: "record read failure",
			inject: func(plane *eventPlane) {
				plane.failReadFor["channel-uid:c2"] = errors.New("record read unavailable")
			},
			clear: func(plane *eventPlane) { delete(plane.failReadFor, "channel-uid:c2") },
		},
	} {
		t.Run("temporarily unreadable target with "+failure.name, func(t *testing.T) {
			plane, _, _, _ := eventFixtureWithEventSource(t, []string{"c1", "c2"})
			plane.failCreateFor["c2"] = true
			first := newSender()
			if _, err := plane.controller(first).Sync(ctx); err != nil {
				t.Fatalf("accept the partial snapshot: %v", err)
			}
			assertPrepared(t, plane, "")
			preparedUID := plane.stored()[0].Spec.AttemptUID

			plane.failCreateFor["c2"] = false
			failure.inject(plane)
			blocked := newSender()
			for round := 1; round <= notification.DefaultMaxAttempts+2; round++ {
				report, err := plane.controller(blocked).Sync(ctx)
				if err != nil {
					t.Fatalf("blocked round %d: %v", round, err)
				}
				if len(report.Problems) == 0 {
					t.Fatalf("blocked round %d reported no problem", round)
				}
			}
			if blocked.Total() != 0 || plane.secretReads("c1") != 0 || plane.secretReads("c2") != 0 {
				t.Fatalf("blocked rounds sent %d and read credentials c1=%d c2=%d, want 0/0/0",
					blocked.Total(), plane.secretReads("c1"), plane.secretReads("c2"))
			}
			assertPrepared(t, plane, preparedUID)
			if first.Total() != 0 {
				t.Fatalf("the partial acceptance sent %d attempts, want none", first.Total())
			}

			failure.clear(plane)
			recovered := newSender()
			if _, err := plane.controller(recovered).Sync(ctx); err != nil {
				t.Fatalf("recover after %s: %v", failure.name, err)
			}
			if recovered.Hits("c1") != 1 || recovered.Hits("c2") != 1 {
				t.Fatalf("recovered round sent c1=%d c2=%d, want 1/1",
					recovered.Hits("c1"), recovered.Hits("c2"))
			}
			if plane.secretReads("c1") != 1 || plane.secretReads("c2") != 1 {
				t.Fatalf("recovered round read credentials c1=%d c2=%d, want 1/1",
					plane.secretReads("c1"), plane.secretReads("c2"))
			}
			records := plane.stored()
			if len(records) != 2 {
				t.Fatalf("recovered snapshot holds %d records, want 2", len(records))
			}
			for _, record := range records {
				if record.Spec.Attempt != 1 || record.Spec.Result != notification.ResultDelivered ||
					!slices.Equal(record.Spec.TriggerChannelUIDs, snapshot) {
					t.Fatalf("recovered record reads %+v", record)
				}
				if record.Spec.Channel == "c1" && record.Spec.AttemptUID != preparedUID {
					t.Fatalf("the prepared attempt changed identity: %q, want %q",
						record.Spec.AttemptUID, preparedUID)
				}
			}
		})
	}

	t.Run("confirmed deleted target lets the remaining target start and a lost result never reuses the attempt", func(t *testing.T) {
		plane, _, _, _ := eventFixtureWithEventSource(t, []string{"c1", "c2"})
		plane.failCreateFor["c2"] = true
		if _, err := plane.controller(newSender()).Sync(ctx); err != nil {
			t.Fatalf("prepare c1 with c2 failing: %v", err)
		}
		prepared := plane.stored()
		if len(prepared) != 1 {
			t.Fatalf("prepared snapshot holds %d records, want 1", len(prepared))
		}
		firstUID := prepared[0].Spec.AttemptUID

		plane.failCreateFor["c2"] = false
		plane.dropChannel("c2")
		plane.failResultFor["c1"] = errors.New("result write unavailable")
		firstSend := newSender()
		if _, err := plane.controller(firstSend).Sync(ctx); err != nil {
			t.Fatalf("start the remaining target: %v", err)
		}
		if firstSend.Total() != 1 || firstSend.Hits("c1") != 1 || firstSend.Hits("c2") != 0 {
			t.Fatalf("first send = %d (c1=%d c2=%d), want only c1",
				firstSend.Total(), firstSend.Hits("c1"), firstSend.Hits("c2"))
		}
		if plane.secretReads("c1") != 1 || plane.secretReads("c2") != 0 {
			t.Fatalf("first send credentials c1=%d c2=%d, want 1/0",
				plane.secretReads("c1"), plane.secretReads("c2"))
		}
		left := recordAtAttempt(t, plane.stored(), "c1", 1)
		if left.Spec.Result != notification.ResultPending || left.Spec.AttemptUID != firstUID {
			t.Fatalf("lost result left %+v, want pending with the original attempt UID", left.Spec)
		}
		assertAttemptPhase(t, left, notification.RecordPhaseStarted)

		delete(plane.failResultFor, "c1")
		retrySends := newSender()
		if _, err := plane.controller(retrySends).Sync(ctx); err != nil {
			t.Fatalf("recover after the lost result: %v", err)
		}
		if retrySends.Hits("c1") != 1 || retrySends.Hits("c2") != 0 || plane.secretReads("c1") != 2 {
			t.Fatalf("retry sent c1=%d c2=%d and read credentials c1=%d, want 1/0/2",
				retrySends.Hits("c1"), retrySends.Hits("c2"), plane.secretReads("c1"))
		}
		records := plane.stored()
		first := recordAtAttempt(t, records, "c1", 1)
		second := recordAtAttempt(t, records, "c1", 2)
		if first.Spec.Result != notification.ResultFailed ||
			first.Spec.Reason != notification.ReasonAttemptInterrupted ||
			first.Spec.AttemptUID != firstUID {
			t.Fatalf("interrupted attempt reads %+v", first.Spec)
		}
		if second.Spec.Result != notification.ResultDelivered ||
			second.Spec.AttemptUID == "" || second.Spec.AttemptUID == firstUID {
			t.Fatalf("retry attempt reads %+v, want a fresh attempt UID", second.Spec)
		}
	})

	t.Run("with the target deleted, the attempt bound settles with zero credentials and sends", func(t *testing.T) {
		plane, _, _, _ := eventFixtureWithEventSource(t, []string{"c1", "c2"})
		plane.failCreateFor["c2"] = true
		if _, err := plane.controller(newSender()).Sync(ctx); err != nil {
			t.Fatalf("prepare c1 with c2 failing: %v", err)
		}
		plane.failCreateFor["c2"] = false
		plane.dropChannel("c2")
		firstUID := recordAtAttempt(t, plane.stored(), "c1", 1).Spec.AttemptUID

		plane.failResultFor["c1"] = errors.New("result write unavailable")
		firstSends := newSender()
		if _, err := plane.controller(firstSends).Sync(ctx); err != nil {
			t.Fatalf("first send with its result unwritten: %v", err)
		}
		if firstSends.Hits("c1") != 1 || plane.secretReads("c1") != 1 {
			t.Fatalf("first send c1=%d credentials=%d, want 1/1",
				firstSends.Hits("c1"), plane.secretReads("c1"))
		}
		delete(plane.failResultFor, "c1")
		if first := recordAtAttempt(t, plane.stored(), "c1", 1); first.Spec.Result != notification.ResultPending {
			t.Fatalf("first attempt reads %+v, want pending with its result unwritten", first.Spec)
		}

		failing := newSender()
		failing.failChannel("c1", errors.New("receiver unavailable"))
		if _, err := plane.controller(failing).Sync(ctx); err != nil {
			t.Fatalf("failed second attempt: %v", err)
		}
		if failing.Total() != 1 || plane.secretReads("c1") != 2 {
			t.Fatalf("second attempt sent %d and read credentials %d, want 1/2",
				failing.Total(), plane.secretReads("c1"))
		}
		records := plane.stored()
		first := recordAtAttempt(t, records, "c1", 1)
		second := recordAtAttempt(t, records, "c1", 2)
		if first.Spec.Result != notification.ResultFailed ||
			first.Spec.Reason != notification.ReasonAttemptInterrupted ||
			first.Spec.AttemptUID != firstUID {
			t.Fatalf("interrupted first attempt reads %+v", first.Spec)
		}
		if second.Spec.Result != notification.ResultFailed || second.Spec.AttemptUID == firstUID {
			t.Fatalf("failed second attempt reads %+v, want a new attempt UID", second.Spec)
		}
		secondUID := second.Spec.AttemptUID

		plane.failResultFor["c1"] = errors.New("result write unavailable")
		thirdSends := newSender()
		if _, err := plane.controller(thirdSends).Sync(ctx); err != nil {
			t.Fatalf("third attempt with an unwritten result: %v", err)
		}
		if thirdSends.Hits("c1") != 1 || plane.secretReads("c1") != 3 {
			t.Fatalf("third attempt sent c1=%d and read credentials %d, want 1/3",
				thirdSends.Hits("c1"), plane.secretReads("c1"))
		}
		records = plane.stored()
		third := recordAtAttempt(t, records, "c1", 3)
		if third.Spec.Result != notification.ResultPending || third.Spec.AttemptUID == secondUID {
			t.Fatalf("third attempt reads %+v, want pending with a fresh UID", third.Spec)
		}

		delete(plane.failResultFor, "c1")
		beforeCredentials := plane.secretReads("c1")
		finalSends := newSender()
		if _, err := plane.controller(finalSends).Sync(ctx); err != nil {
			t.Fatalf("settle the interrupted bound attempt: %v", err)
		}
		if finalSends.Total() != 0 || plane.secretReads("c1") != beforeCredentials {
			t.Fatalf("bound recovery sent %d and read %d extra credentials, want none",
				finalSends.Total(), plane.secretReads("c1")-beforeCredentials)
		}
		records = plane.stored()
		if len(records) != 3 || len(recordsForChannel(records, "c2")) != 0 {
			t.Fatalf("bound recovery holds %+v, want three c1 attempts and no c2 record", records)
		}
		third = recordAtAttempt(t, records, "c1", 3)
		if third.Spec.Result != notification.ResultFailed ||
			third.Spec.Reason != notification.ReasonAttemptInterrupted {
			t.Fatalf("third attempt reads %+v, want interrupted", third.Spec)
		}
	})

	for _, failure := range []struct {
		name   string
		inject func(*eventPlane)
		clear  func(*eventPlane)
	}{
		{
			name: "phase write failure",
			inject: func(plane *eventPlane) {
				plane.failPhaseFor["c1"] = errors.New("phase write unavailable")
			},
			clear: func(plane *eventPlane) { delete(plane.failPhaseFor, "c1") },
		},
		{
			name: "phase write conflict",
			inject: func(plane *eventPlane) {
				plane.conflictPhase["c1"] = true
			},
			clear: func(plane *eventPlane) { delete(plane.conflictPhase, "c1") },
		},
	} {
		t.Run("pre-send "+failure.name+" blocks credentials and keeps the prepared identity", func(t *testing.T) {
			plane, _, _, _ := eventFixtureWithEventSource(t, []string{"c1"})
			failure.inject(plane)
			blocked := newSender()
			report, err := plane.controller(blocked).Sync(ctx)
			if err != nil {
				t.Fatalf("round with %s: %v", failure.name, err)
			}
			if blocked.Total() != 0 || plane.secretReads("c1") != 0 {
				t.Fatalf("blocked round sent %d and read %d credentials, want 0/0",
					blocked.Total(), plane.secretReads("c1"))
			}
			if len(report.Problems) == 0 {
				t.Fatal("blocked round reported no problem")
			}
			prepared := plane.stored()
			if len(prepared) != 1 || prepared[0].Spec.Result != notification.ResultPending ||
				prepared[0].Spec.Attempt != 1 || prepared[0].Spec.AttemptUID == "" {
				t.Fatalf("blocked round stored %+v, want one prepared attempt", prepared)
			}
			assertAttemptPhase(t, prepared[0], notification.RecordPhasePrepared)
			attemptUID := prepared[0].Spec.AttemptUID

			failure.clear(plane)
			recovered := newSender()
			if _, err := plane.controller(recovered).Sync(ctx); err != nil {
				t.Fatalf("recover after %s: %v", failure.name, err)
			}
			if recovered.Hits("c1") != 1 || plane.secretReads("c1") != 1 {
				t.Fatalf("recovered round sent c1=%d and read credentials %d, want 1/1",
					recovered.Hits("c1"), plane.secretReads("c1"))
			}
			delivered := recordAtAttempt(t, plane.stored(), "c1", 1)
			if delivered.Spec.Result != notification.ResultDelivered || delivered.Spec.AttemptUID != attemptUID {
				t.Fatalf("recovered attempt reads %+v, want the original UID delivered", delivered.Spec)
			}
		})
	}

	t.Run("unknown pre-send write result is recovered from the stored phase", func(t *testing.T) {
		plane, _, _, _ := eventFixtureWithEventSource(t, []string{"c1"})
		plane.unknownPhase["c1"] = errors.New("phase write response lost")
		blocked := newSender()
		if _, err := plane.controller(blocked).Sync(ctx); err != nil {
			t.Fatalf("round with an unknown phase write result: %v", err)
		}
		if blocked.Total() != 0 || plane.secretReads("c1") != 0 {
			t.Fatalf("unknown phase write result sent %d and read %d credentials, want 0/0",
				blocked.Total(), plane.secretReads("c1"))
		}
		started := plane.stored()
		if len(started) != 1 || started[0].Spec.Result != notification.ResultPending {
			t.Fatalf("unknown phase result stored %+v, want one pending record", started)
		}
		assertAttemptPhase(t, started[0], notification.RecordPhaseStarted)
		firstUID := started[0].Spec.AttemptUID

		delete(plane.unknownPhase, "c1")
		recovered := newSender()
		if _, err := plane.controller(recovered).Sync(ctx); err != nil {
			t.Fatalf("recover the unknown phase result: %v", err)
		}
		if recovered.Hits("c1") != 1 || plane.secretReads("c1") != 1 {
			t.Fatalf("recovery sent c1=%d and read credentials %d, want 1/1",
				recovered.Hits("c1"), plane.secretReads("c1"))
		}
		records := plane.stored()
		first := recordAtAttempt(t, records, "c1", 1)
		second := recordAtAttempt(t, records, "c1", 2)
		if first.Spec.Result != notification.ResultFailed ||
			first.Spec.Reason != notification.ReasonAttemptInterrupted ||
			first.Spec.AttemptUID != firstUID {
			t.Fatalf("started attempt reads %+v, want interrupted with its original UID", first.Spec)
		}
		if second.Spec.Result != notification.ResultDelivered ||
			second.Spec.AttemptUID == "" || second.Spec.AttemptUID == firstUID {
			t.Fatalf("retry reads %+v, want a fresh attempt UID", second.Spec)
		}
	})
}

// TestStateTrigger__recovers_only_frozen_targets_from_internal_annotation
// covers proposal v1 ②: the first record's internal annotation stores the
// sorted, deduplicated target UIDs, recovery ignores later subscription
// changes, pure prepared records keep their identity, started records retry
// with fresh identities, delivered targets are not resent, and state specs
// never carry Event-only fields.
func TestStateTrigger__recovers_only_frozen_targets_from_internal_annotation(t *testing.T) {
	ctx := context.Background()
	originalTargets := []string{"channel-uid:c1", "channel-uid:c2"}

	assertStateRecord := func(t *testing.T, record notification.Record, transition time.Time) {
		t.Helper()
		if record.Spec.SourceEventUID != "" || len(record.Spec.TriggerChannelUIDs) != 0 {
			t.Fatalf("state record carries Event-only fields: %+v", record.Spec)
		}
		if !record.Spec.At.Equal(transition) || record.Spec.ChannelUID == "" {
			t.Fatalf("state record identity reads %+v", record.Spec)
		}
		if got := storedTargetUIDs(t, record); !slices.Equal(got, originalTargets) {
			t.Fatalf("state record targets = %v, want %v", got, originalTargets)
		}
	}

	t.Run("partial ledger keeps the prepared target and ignores a later subscription channel", func(t *testing.T) {
		plane, _, _, transition := stateFixture(t, []string{"c1", "c2"})
		plane.addChannel("c3", "https://c3.example.test/hook", "secret-c3")
		plane.failCreateFor["c2"] = true
		if _, err := plane.controller(newSender()).Sync(ctx); err != nil {
			t.Fatalf("accept the partial transition: %v", err)
		}
		prepared := plane.stored()
		if len(prepared) != 1 || prepared[0].Spec.Channel != "c1" ||
			prepared[0].Spec.Attempt != 1 || prepared[0].Spec.Result != notification.ResultPending {
			t.Fatalf("partial transition stored %+v", prepared)
		}
		assertAttemptPhase(t, prepared[0], notification.RecordPhasePrepared)
		assertStateRecord(t, prepared[0], transition)
		preparedUID := prepared[0].Spec.AttemptUID

		plane.setChannels("apps", []string{"c1", "c3"})
		plane.failCreateFor["c2"] = false
		sends := newSender()
		if _, err := plane.controller(sends).Sync(ctx); err != nil {
			t.Fatalf("recover the partial transition: %v", err)
		}
		if sends.Hits("c1") != 1 || sends.Hits("c2") != 1 || sends.Hits("c3") != 0 {
			t.Fatalf("recovery sent c1=%d c2=%d c3=%d, want 1/1/0",
				sends.Hits("c1"), sends.Hits("c2"), sends.Hits("c3"))
		}
		if plane.secretReads("c1") != 1 || plane.secretReads("c2") != 1 || plane.secretReads("c3") != 0 {
			t.Fatalf("recovery credentials c1=%d c2=%d c3=%d, want 1/1/0",
				plane.secretReads("c1"), plane.secretReads("c2"), plane.secretReads("c3"))
		}
		records := plane.stored()
		if len(records) != 2 || len(recordsForChannel(records, "c3")) != 0 {
			t.Fatalf("recovery stored %+v, want only c1 and c2", records)
		}
		c1 := recordAtAttempt(t, records, "c1", 1)
		c2 := recordAtAttempt(t, records, "c2", 1)
		if c1.Spec.Result != notification.ResultDelivered || c1.Spec.AttemptUID != preparedUID {
			t.Fatalf("prepared c1 reads %+v, want delivered with its original UID", c1.Spec)
		}
		if c2.Spec.Result != notification.ResultDelivered || c2.Spec.AttemptUID == "" {
			t.Fatalf("created c2 reads %+v, want first-attempt delivery", c2.Spec)
		}
		assertStateRecord(t, c1, transition)
		assertStateRecord(t, c2, transition)

		plane.setChannels("apps", []string{"c1", "c2", "c3"})
		replay := newSender()
		if _, err := plane.controller(replay).Sync(ctx); err != nil {
			t.Fatalf("replay the completed transition: %v", err)
		}
		if replay.Total() != 0 || plane.secretReads("c3") != 0 || len(plane.stored()) != 2 {
			t.Fatalf("replay sent %d, read c3 credentials %d, left %d records; want 0/0/2",
				replay.Total(), plane.secretReads("c3"), len(plane.stored()))
		}
	})

	t.Run("all sends with unwritten results retry only the original targets with fresh identities", func(t *testing.T) {
		plane, _, _, transition := stateFixture(t, []string{"c1", "c2"})
		plane.addChannel("c3", "https://c3.example.test/hook", "secret-c3")
		plane.failResultFor["c1"] = errors.New("result write unavailable")
		plane.failResultFor["c2"] = errors.New("result write unavailable")
		first := newSender()
		if _, err := plane.controller(first).Sync(ctx); err != nil {
			t.Fatalf("send both original targets: %v", err)
		}
		if first.Hits("c1") != 1 || first.Hits("c2") != 1 ||
			plane.secretReads("c1") != 1 || plane.secretReads("c2") != 1 {
			t.Fatalf("first round sent c1=%d c2=%d and read credentials c1=%d c2=%d, want 1/1/1/1",
				first.Hits("c1"), first.Hits("c2"), plane.secretReads("c1"), plane.secretReads("c2"))
		}
		before := plane.stored()
		if len(before) != 2 {
			t.Fatalf("sent transition holds %d records, want 2", len(before))
		}
		for _, record := range before {
			if record.Spec.Result != notification.ResultPending || record.Spec.Attempt != 1 {
				t.Fatalf("unwritten result left %+v, want pending attempt 1", record.Spec)
			}
			assertAttemptPhase(t, record, notification.RecordPhaseStarted)
		}
		c1FirstUID := recordAtAttempt(t, before, "c1", 1).Spec.AttemptUID
		c2FirstUID := recordAtAttempt(t, before, "c2", 1).Spec.AttemptUID

		plane.setChannels("apps", []string{"c1", "c3"})
		delete(plane.failResultFor, "c1")
		delete(plane.failResultFor, "c2")
		recovered := newSender()
		if _, err := plane.controller(recovered).Sync(ctx); err != nil {
			t.Fatalf("recover after the subscription change: %v", err)
		}
		if recovered.Hits("c1") != 1 || recovered.Hits("c2") != 1 || recovered.Hits("c3") != 0 {
			t.Fatalf("recovery sent c1=%d c2=%d c3=%d, want 1/1/0",
				recovered.Hits("c1"), recovered.Hits("c2"), recovered.Hits("c3"))
		}
		if plane.secretReads("c3") != 0 {
			t.Fatalf("recovery read %d c3 credentials, want none", plane.secretReads("c3"))
		}
		records := plane.stored()
		if len(records) != 4 || len(recordsForChannel(records, "c3")) != 0 {
			t.Fatalf("recovery stored %+v, want c1/c2 with two attempts each and no c3", records)
		}
		for channel, firstUID := range map[string]string{"c1": c1FirstUID, "c2": c2FirstUID} {
			firstRecord := recordAtAttempt(t, records, channel, 1)
			secondRecord := recordAtAttempt(t, records, channel, 2)
			if firstRecord.Spec.Result != notification.ResultFailed ||
				firstRecord.Spec.Reason != notification.ReasonAttemptInterrupted ||
				firstRecord.Spec.AttemptUID != firstUID {
				t.Fatalf("%s interrupted attempt reads %+v", channel, firstRecord.Spec)
			}
			if secondRecord.Spec.Result != notification.ResultDelivered ||
				secondRecord.Spec.AttemptUID == "" || secondRecord.Spec.AttemptUID == firstUID {
				t.Fatalf("%s retry reads %+v, want a fresh attempt UID", channel, secondRecord.Spec)
			}
			assertStateRecord(t, firstRecord, transition)
			assertStateRecord(t, secondRecord, transition)
		}
	})

	t.Run("a delivered target is not resent when the subscription later changes", func(t *testing.T) {
		plane, _, _, transition := stateFixture(t, []string{"c1", "c2"})
		plane.addChannel("c3", "https://c3.example.test/hook", "secret-c3")
		plane.failResultFor["c2"] = errors.New("result write unavailable")
		first := newSender()
		if _, err := plane.controller(first).Sync(ctx); err != nil {
			t.Fatalf("send both original targets: %v", err)
		}
		if first.Hits("c1") != 1 || first.Hits("c2") != 1 {
			t.Fatalf("first round sent c1=%d c2=%d, want 1/1", first.Hits("c1"), first.Hits("c2"))
		}
		before := plane.stored()
		if recordAtAttempt(t, before, "c1", 1).Spec.Result != notification.ResultDelivered ||
			recordAtAttempt(t, before, "c2", 1).Spec.Result != notification.ResultPending {
			t.Fatalf("first round records read %+v", before)
		}
		c2FirstUID := recordAtAttempt(t, before, "c2", 1).Spec.AttemptUID

		plane.setChannels("apps", []string{"c1", "c3"})
		delete(plane.failResultFor, "c2")
		recovered := newSender()
		if _, err := plane.controller(recovered).Sync(ctx); err != nil {
			t.Fatalf("recover after the subscription change: %v", err)
		}
		if recovered.Hits("c1") != 0 || recovered.Hits("c2") != 1 || recovered.Hits("c3") != 0 {
			t.Fatalf("recovery sent c1=%d c2=%d c3=%d, want 0/1/0",
				recovered.Hits("c1"), recovered.Hits("c2"), recovered.Hits("c3"))
		}
		if plane.secretReads("c1") != 1 || plane.secretReads("c3") != 0 {
			t.Fatalf("recovery credentials c1=%d c3=%d, want 1/0",
				plane.secretReads("c1"), plane.secretReads("c3"))
		}
		records := plane.stored()
		if len(records) != 3 || len(recordsForChannel(records, "c3")) != 0 {
			t.Fatalf("recovery stored %+v, want c1 delivered plus c2's retry", records)
		}
		c2First := recordAtAttempt(t, records, "c2", 1)
		c2Second := recordAtAttempt(t, records, "c2", 2)
		if c2First.Spec.Result != notification.ResultFailed ||
			c2First.Spec.Reason != notification.ReasonAttemptInterrupted ||
			c2First.Spec.AttemptUID != c2FirstUID {
			t.Fatalf("c2 interrupted attempt reads %+v", c2First.Spec)
		}
		if c2Second.Spec.Result != notification.ResultDelivered ||
			c2Second.Spec.AttemptUID == "" || c2Second.Spec.AttemptUID == c2FirstUID {
			t.Fatalf("c2 retry reads %+v, want a fresh attempt UID", c2Second.Spec)
		}
		assertStateRecord(t, c2Second, transition)
	})

	t.Run("missing target annotation is not inferred from the current subscription", func(t *testing.T) {
		plane, _, _, _ := stateFixture(t, []string{"c1", "c2"})
		plane.addChannel("c3", "https://c3.example.test/hook", "secret-c3")
		plane.failCreateFor["c2"] = true
		if _, err := plane.controller(newSender()).Sync(ctx); err != nil {
			t.Fatalf("prepare the partial transition: %v", err)
		}
		plane.mutex.Lock()
		plane.records[0].Annotations = nil
		plane.mutex.Unlock()
		plane.failCreateFor["c2"] = false
		plane.setChannels("apps", []string{"c1", "c3"})

		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("recover without the frozen target annotation: %v", err)
		}
		if len(report.Problems) == 0 {
			t.Fatal("missing target annotation reported no problem")
		}
		if sends.Total() != 0 || plane.secretReads("c1") != 0 ||
			plane.secretReads("c2") != 0 || plane.secretReads("c3") != 0 {
			t.Fatalf("missing annotation sent %d and read credentials c1=%d c2=%d c3=%d, want none",
				sends.Total(), plane.secretReads("c1"), plane.secretReads("c2"), plane.secretReads("c3"))
		}
		if len(plane.stored()) != 1 {
			t.Fatalf("missing annotation changed records: %+v", plane.stored())
		}
	})
}

// TestEventTrigger__barrier_skips_only_a_confirmed_deletion verifies an
// existing channel that is temporarily undeliverable still blocks the shared
// first-send barrier (revision 1). Only an authoritative missing-UID result can
// skip a target, and a same-name replacement with a new UID never substitutes
// for the frozen original.
func TestEventTrigger__barrier_skips_only_a_confirmed_deletion(t *testing.T) {
	ctx := context.Background()
	triggerUID := expectedTriggerUID("event-state", "subscription-uid:apps")
	snapshot := []string{"channel-uid:c1", "channel-uid:c2"}

	preparePartial := func(t *testing.T) (*eventPlane, notification.Record) {
		t.Helper()
		plane, _, _, _ := eventFixtureWithEventSource(t, []string{"c1", "c2"})
		plane.failCreateFor["c2"] = true
		first := newSender()
		if _, err := plane.controller(first).Sync(ctx); err != nil {
			t.Fatalf("accept the partial snapshot: %v", err)
		}
		if first.Total() != 0 || plane.secretReads("c1") != 0 || plane.secretReads("c2") != 0 {
			t.Fatalf("the partial acceptance sent %d and read credentials c1=%d c2=%d, want 0/0/0",
				first.Total(), plane.secretReads("c1"), plane.secretReads("c2"))
		}
		records := plane.stored()
		if len(records) != 1 {
			t.Fatalf("the partial snapshot holds %d records, want only c1", len(records))
		}
		prepared := records[0]
		if prepared.Spec.Channel != "c1" || prepared.Spec.Attempt != 1 ||
			prepared.Spec.Result != notification.ResultPending ||
			prepared.Spec.TriggerUID != triggerUID ||
			!slices.Equal(prepared.Spec.TriggerChannelUIDs, snapshot) {
			t.Fatalf("the prepared record reads %+v", prepared)
		}
		assertAttemptPhase(t, prepared, notification.RecordPhasePrepared)
		if prepared.Spec.AttemptUID == "" || prepared.ResourceVersion == "" {
			t.Fatalf("the prepared record lacks its attempt or version identity: %+v", prepared)
		}
		return plane, prepared
	}

	t.Run("same UID undeliverable config blocks the group until recovery", func(t *testing.T) {
		plane, prepared := preparePartial(t)
		plane.failCreateFor["c2"] = false
		plane.addLegacyChannel("c2", "https://c2.example.test/hook")

		for round := 1; round <= notification.DefaultMaxAttempts+1; round++ {
			sends := newSender()
			report, err := plane.controller(sends).Sync(ctx)
			if err != nil {
				t.Fatalf("undeliverable round %d: %v", round, err)
			}
			if len(report.Problems) == 0 {
				t.Fatalf("undeliverable round %d reported no problem", round)
			}
			if sends.Total() != 0 || plane.secretReads("c1") != 0 || plane.secretReads("c2") != 0 {
				t.Fatalf("undeliverable round %d sent %d and read credentials c1=%d c2=%d, want 0/0/0",
					round, sends.Total(), plane.secretReads("c1"), plane.secretReads("c2"))
			}
			records := plane.stored()
			if len(records) != 1 {
				t.Fatalf("undeliverable round %d holds %+v, want only the prepared c1 record", round, records)
			}
			got := records[0]
			if got.ResourceVersion != prepared.ResourceVersion ||
				got.Spec.AttemptUID != prepared.Spec.AttemptUID ||
				got.Spec.Attempt != 1 || got.Spec.Result != notification.ResultPending ||
				!slices.Equal(got.Spec.TriggerChannelUIDs, snapshot) {
				t.Fatalf("undeliverable round %d changed the prepared record: %+v", round, got)
			}
			assertAttemptPhase(t, got, notification.RecordPhasePrepared)
		}

		plane.addChannel("c2", "https://c2.example.test/hook", "secret-c2")
		sends := newSender()
		if _, err := plane.controller(sends).Sync(ctx); err != nil {
			t.Fatalf("recover after restoring the same UID: %v", err)
		}
		if sends.Hits("c1") != 1 || sends.Hits("c2") != 1 ||
			plane.secretReads("c1") != 1 || plane.secretReads("c2") != 1 {
			t.Fatalf("recovered round sent c1=%d c2=%d and read credentials c1=%d c2=%d, want 1/1/1/1",
				sends.Hits("c1"), sends.Hits("c2"), plane.secretReads("c1"), plane.secretReads("c2"))
		}
		records := plane.stored()
		if len(records) != 2 {
			t.Fatalf("recovered snapshot holds %+v, want two first-attempt records", records)
		}
		c1 := recordAtAttempt(t, records, "c1", 1)
		c2 := recordAtAttempt(t, records, "c2", 1)
		if c1.Spec.Result != notification.ResultDelivered ||
			c1.Spec.AttemptUID != prepared.Spec.AttemptUID ||
			!slices.Equal(c1.Spec.TriggerChannelUIDs, snapshot) {
			t.Fatalf("recovered c1 reads %+v, want the original prepared attempt delivered", c1)
		}
		if c2.Spec.Result != notification.ResultDelivered ||
			c2.Spec.AttemptUID == "" || c2.Spec.AttemptUID == prepared.Spec.AttemptUID ||
			!slices.Equal(c2.Spec.TriggerChannelUIDs, snapshot) {
			t.Fatalf("recovered c2 reads %+v, want its first attempt delivered", c2)
		}
	})

	t.Run("confirmed deletion skips a same-name replacement without sending", func(t *testing.T) {
		plane, prepared := preparePartial(t)
		plane.failCreateFor["c2"] = false
		plane.dropChannel("c2")
		plane.addChannelWithUID("c2", "channel-uid:c2-replacement",
			"https://c2-new.example.test/hook", "secret-c2-new")

		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("start c1 after deleting the original c2: %v", err)
		}
		if len(report.Problems) == 0 {
			t.Fatal("the confirmed deleted snapshot target reported no problem")
		}
		if sends.Hits("c1") != 1 || sends.Hits("c2") != 0 ||
			plane.secretReads("c1") != 1 || plane.secretReads("c2") != 0 {
			t.Fatalf("deleted-target round sent c1=%d c2=%d and read credentials c1=%d c2=%d, want 1/0/1/0",
				sends.Hits("c1"), sends.Hits("c2"), plane.secretReads("c1"), plane.secretReads("c2"))
		}
		records := plane.stored()
		if len(records) != 1 {
			t.Fatalf("deleted-target round holds %+v, want only c1's original record", records)
		}
		c1 := records[0]
		if c1.Spec.Channel != "c1" || c1.Spec.Result != notification.ResultDelivered ||
			c1.Spec.AttemptUID != prepared.Spec.AttemptUID ||
			!slices.Equal(c1.Spec.TriggerChannelUIDs, snapshot) {
			t.Fatalf("deleted-target round changed c1: %+v", c1)
		}
	})
}

// TestEventTrigger__barrier_keeps_group_confirmed_records_on_a_channel_read_failure
// verifies revision 2: a group query that confirmed C1 Delivered and C2
// prepared still proves the barrier crossed when the later C1 single-channel
// read fails. C2 advances with its original prepared identity, while a control
// group with no crossed-barrier evidence stays at zero credentials and sends.
func TestEventTrigger__barrier_keeps_group_confirmed_records_on_a_channel_read_failure(t *testing.T) {
	ctx := context.Background()
	triggerUID := expectedTriggerUID("event-state", "subscription-uid:apps")
	snapshot := []string{"channel-uid:c1", "channel-uid:c2"}

	newRecord := func(event notification.Event, channel, attemptUID, result string, phase string) notification.Record {
		annotations := map[string]string{}
		if phase != "" {
			annotations[notification.RecordAttemptPhaseAnnotation] = phase
		}
		if len(annotations) == 0 {
			annotations = nil
		}
		return notification.Record{
			Name: "delivery-" + channel + "-1",
			Spec: notification.RecordSpec{
				TriggerUID: triggerUID, SourceEventUID: event.UID,
				TriggerChannelUIDs: append([]string(nil), snapshot...),
				Channel:            channel, ChannelUID: "channel-uid:" + channel,
				Subscription: "apps", SubscriptionUID: "subscription-uid:apps",
				Source: event.Source, SourceUID: event.SourceUID,
				AttemptUID: attemptUID, Attempt: 1,
				At: event.CreationTimestamp, Result: result,
			},
			Annotations: annotations,
		}
	}

	t.Run("group-confirmed delivered record survives a later single-channel read failure", func(t *testing.T) {
		plane, _, _, event := eventFixtureWithEventSource(t, []string{"c1", "c2"})
		plane.setRecord(newRecord(event, "c1", "attempt-c1-delivered",
			notification.ResultDelivered, notification.RecordPhaseStarted))
		plane.setRecord(newRecord(event, "c2", "attempt-c2-prepared",
			notification.ResultPending, notification.RecordPhasePrepared))
		before := map[string]notification.Record{}
		for _, record := range plane.stored() {
			before[record.Spec.Channel] = record
		}
		plane.failReadFor["channel-uid:c1"] = errors.New("single-channel record read unavailable")

		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("advance c2 after the group-confirmed barrier: %v", err)
		}
		if len(report.Problems) == 0 {
			t.Fatal("the failed single-channel read reported no problem")
		}
		if sends.Hits("c1") != 0 || sends.Hits("c2") != 1 ||
			plane.secretReads("c1") != 0 || plane.secretReads("c2") != 1 {
			t.Fatalf("recovery sent c1=%d c2=%d and read credentials c1=%d c2=%d, want 0/1/0/1",
				sends.Hits("c1"), sends.Hits("c2"), plane.secretReads("c1"), plane.secretReads("c2"))
		}
		records := plane.stored()
		if len(records) != 2 {
			t.Fatalf("recovery stored %+v, want no new attempt records", records)
		}
		c1 := recordAtAttempt(t, records, "c1", 1)
		if c1.ResourceVersion != before["c1"].ResourceVersion ||
			c1.Spec.Result != notification.ResultDelivered ||
			c1.Spec.AttemptUID != "attempt-c1-delivered" {
			t.Fatalf("c1 changed after a failed single-channel read: %+v", c1)
		}
		c2 := recordAtAttempt(t, records, "c2", 1)
		if c2.Spec.Result != notification.ResultDelivered ||
			c2.Spec.AttemptUID != "attempt-c2-prepared" {
			t.Fatalf("c2 did not use its prepared identity: %+v", c2)
		}
		assertAttemptPhase(t, c2, notification.RecordPhaseStarted)
	})

	t.Run("control with an unconfirmed target and no crossed evidence stays blocked", func(t *testing.T) {
		plane, _, _, event := eventFixtureWithEventSource(t, []string{"c1", "c2"})
		plane.setRecord(newRecord(event, "c1", "attempt-c1-prepared",
			notification.ResultPending, notification.RecordPhasePrepared))
		initial := plane.stored()
		plane.failReadFor["channel-uid:c1"] = errors.New("single-channel record read unavailable")

		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("control round with a read failure: %v", err)
		}
		if len(report.Problems) == 0 {
			t.Fatal("the control read failure reported no problem")
		}
		if sends.Total() != 0 || plane.secretReads("c1") != 0 || plane.secretReads("c2") != 0 {
			t.Fatalf("control round sent %d and read credentials c1=%d c2=%d, want 0/0/0",
				sends.Total(), plane.secretReads("c1"), plane.secretReads("c2"))
		}
		records := plane.stored()
		if len(records) != 1 || records[0].ResourceVersion != initial[0].ResourceVersion ||
			records[0].Spec.Result != notification.ResultPending ||
			records[0].Spec.AttemptUID != "attempt-c1-prepared" {
			t.Fatalf("control round changed the prepared record: %+v", records)
		}
		assertAttemptPhase(t, records[0], notification.RecordPhasePrepared)
	})

	t.Run("an unmarked legacy pending record alone does not cross the barrier", func(t *testing.T) {
		plane, _, _, event := eventFixtureWithEventSource(t, []string{"c1", "c2"})
		plane.setRecord(newRecord(event, "c1", "attempt-legacy-unmarked",
			notification.ResultPending, ""))
		initial := plane.stored()
		plane.failReadFor["channel-uid:c2"] = errors.New("single-channel record read unavailable")

		sends := newSender()
		report, err := plane.controller(sends).Sync(ctx)
		if err != nil {
			t.Fatalf("legacy-pending barrier round: %v", err)
		}
		if len(report.Problems) == 0 {
			t.Fatal("the legacy-pending barrier read failure reported no problem")
		}
		if sends.Total() != 0 || plane.secretReads("c1") != 0 || plane.secretReads("c2") != 0 {
			t.Fatalf("legacy-pending round sent %d and read credentials c1=%d c2=%d, want 0/0/0",
				sends.Total(), plane.secretReads("c1"), plane.secretReads("c2"))
		}
		records := plane.stored()
		if len(records) != 1 || records[0].ResourceVersion != initial[0].ResourceVersion ||
			records[0].Spec.Result != notification.ResultPending ||
			records[0].Spec.AttemptUID != "attempt-legacy-unmarked" {
			t.Fatalf("legacy-pending round changed the record: %+v", records)
		}
		if _, ok := records[0].Annotations[notification.RecordAttemptPhaseAnnotation]; ok {
			t.Fatalf("legacy-pending record gained a phase annotation: %+v", records[0].Annotations)
		}
	})
}

// TestEventTrigger__treats_a_phase_missing_legacy_pending_as_interrupted is
// the independent revision-3 assertion: the old record has a valid snapshot,
// version and unrelated annotation but lacks only its phase marker. Before the
// first credential request, the old record must be interrupted with its old
// identity and a new started attempt must exist under a fresh UID and attempt.
func TestEventTrigger__treats_a_phase_missing_legacy_pending_as_interrupted(t *testing.T) {
	ctx := context.Background()
	plane, _, _, event := eventFixtureWithEventSource(t, []string{"c1"})
	triggerUID := expectedTriggerUID("event-state", "subscription-uid:apps")
	snapshot := []string{"channel-uid:c1"}
	plane.setRecord(notification.Record{
		Name: "delivery-legacy-phase-missing-1",
		Spec: notification.RecordSpec{
			TriggerUID: triggerUID, SourceEventUID: event.UID,
			TriggerChannelUIDs: snapshot,
			Channel:            "c1", ChannelUID: "channel-uid:c1",
			Subscription: "apps", SubscriptionUID: "subscription-uid:apps",
			Source: event.Source, SourceUID: event.SourceUID,
			AttemptUID: "attempt-legacy-phase-missing",
			Attempt:    1, At: event.CreationTimestamp, Result: notification.ResultPending,
		},
		Annotations: map[string]string{"example.test/keep": "present"},
	})
	initial := plane.stored()
	if len(initial) != 1 || initial[0].ResourceVersion == "" {
		t.Fatalf("the legacy fixture lacks valid version metadata: %+v", initial)
	}

	var atFirstCredential []notification.Record
	sends := newSender()
	controller := plane.controller(sends)
	controller.Secrets = observingSecretSource{
		plane: plane,
		onRequest: func() {
			if atFirstCredential == nil {
				atFirstCredential = plane.stored()
			}
		},
	}
	report, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("recover the phase-missing legacy pending record: %v", err)
	}
	if len(report.Problems) != 0 {
		t.Fatalf("recovery reported %v, want none", report.Problems)
	}
	if atFirstCredential == nil {
		t.Fatal("no credential request was observed")
	}
	if len(atFirstCredential) != 2 {
		t.Fatalf("records at first credential request = %+v, want interrupted attempt and started retry", atFirstCredential)
	}
	oldAtCredential := recordAtAttempt(t, atFirstCredential, "c1", 1)
	newAtCredential := recordAtAttempt(t, atFirstCredential, "c1", 2)
	if oldAtCredential.Spec.Result != notification.ResultFailed ||
		oldAtCredential.Spec.Reason != notification.ReasonAttemptInterrupted ||
		oldAtCredential.Spec.AttemptUID != "attempt-legacy-phase-missing" {
		t.Fatalf("old attempt at first credential request reads %+v, want interrupted with its old UID", oldAtCredential)
	}
	if newAtCredential.Spec.Result != notification.ResultPending ||
		newAtCredential.Spec.AttemptUID == "" ||
		newAtCredential.Spec.AttemptUID == oldAtCredential.Spec.AttemptUID {
		t.Fatalf("new attempt at first credential request reads %+v, want a fresh pending attempt", newAtCredential)
	}
	assertAttemptPhase(t, newAtCredential, notification.RecordPhaseStarted)
	if !slices.Equal(newAtCredential.Spec.TriggerChannelUIDs, snapshot) {
		t.Fatalf("new attempt snapshot = %v, want %v", newAtCredential.Spec.TriggerChannelUIDs, snapshot)
	}

	if sends.Hits("c1") != 1 || plane.secretReads("c1") != 1 {
		t.Fatalf("recovery sent c1=%d and read credentials %d, want one send and one credential request",
			sends.Hits("c1"), plane.secretReads("c1"))
	}
	records := plane.stored()
	if len(records) != 2 {
		t.Fatalf("recovery stored %+v, want exactly two attempts", records)
	}
	oldAfter := recordAtAttempt(t, records, "c1", 1)
	newAfter := recordAtAttempt(t, records, "c1", 2)
	if oldAfter.Spec.Result != notification.ResultFailed ||
		oldAfter.Spec.Reason != notification.ReasonAttemptInterrupted ||
		oldAfter.Spec.AttemptUID != "attempt-legacy-phase-missing" {
		t.Fatalf("old attempt after recovery reads %+v, want interrupted", oldAfter)
	}
	if newAfter.Spec.Result != notification.ResultDelivered ||
		newAfter.Spec.AttemptUID != newAtCredential.Spec.AttemptUID {
		t.Fatalf("new attempt after recovery reads %+v, want the started attempt delivered", newAfter)
	}
	assertAttemptPhase(t, newAfter, notification.RecordPhaseStarted)
}

// observingSecretSource reports the first credential request before delegating
// to the fixture, so the test can inspect the persisted state at that moment.
type observingSecretSource struct {
	plane     *eventPlane
	onRequest func()
}

func (s observingSecretSource) Secret(ctx context.Context, channel string) (string, bool, error) {
	if s.onRequest != nil {
		s.onRequest()
	}
	return s.plane.Secret(ctx, channel)
}
