package backend

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// The exact resources the delivery controller observes and writes
// (KOSD-C-107). The event stream is the one core-group read; the three classes
// live in the extension's own group.
var (
	ChannelResource = schema.GroupVersionResource{
		Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceChannel,
	}
	SubscriptionResource = schema.GroupVersionResource{
		Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceSubscription,
	}
	DeliveryRecordResource = schema.GroupVersionResource{
		Group: notification.APIGroup, Version: notification.ObjectVersion, Resource: notification.ResourceDeliveryRecord,
	}
	EventResource = schema.GroupVersionResource{Version: "v1", Resource: "events"}
)

// applicationGroup is the API group that stores the Application kind, which the
// product names by the core group in an object reference.
const applicationGroup = "kos.tsic.top"

// DynamicReader is the native adapter for the objects the delivery controller
// reads and the records it writes (KOSD-C-107). It talks to the run kernel with
// the backend's own ServiceAccount and never goes through the control plane.
type DynamicReader struct {
	// Client is the dynamic client built from the backend's own identity.
	Client dynamic.Interface
	// Mapper resolves the source object kind an observed state belongs to. It
	// is optional: without one only the product's Application source state is
	// resolvable.
	Mapper meta.RESTMapper
}

// NewDynamicReader builds the adapter.
func NewDynamicReader(client dynamic.Interface, mapper meta.RESTMapper) (*DynamicReader, error) {
	if client == nil {
		return nil, fmt.Errorf("notification backend: the native client is required")
	}
	return &DynamicReader{Client: client, Mapper: mapper}, nil
}

// Subscriptions lists the established subscriptions (NOTIFY-C-2).
func (d *DynamicReader) Subscriptions(ctx context.Context) ([]notification.SubscriptionState, error) {
	list, err := d.Client.Resource(SubscriptionResource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list subscriptions: %w", err)
	}
	states := make([]notification.SubscriptionState, 0, len(list.Items))
	for index := range list.Items {
		state, err := subscriptionState(&list.Items[index])
		if err != nil {
			return nil, err
		}
		states = append(states, state)
	}
	sort.Slice(states, func(left, right int) bool { return states[left].Name < states[right].Name })
	return states, nil
}

// Channel reads one channel with the identity a credential request names
// (NOTIFY-C-10).
func (d *DynamicReader) Channel(ctx context.Context, name string) (notification.Channel, bool, error) {
	object, err := d.Client.Resource(ChannelResource).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return notification.Channel{}, false, nil
	}
	if err != nil {
		return notification.Channel{}, false, fmt.Errorf("read channel %s: %w", name, err)
	}
	channel, err := channelOf(object)
	if err != nil {
		return notification.Channel{}, false, err
	}
	return channel, true, nil
}

// ChannelByUID resolves one channel by its immutable UID for an accepted
// event's frozen snapshot, even after the subscription stops naming it
// (NOTIFY-C-2).
func (d *DynamicReader) ChannelByUID(ctx context.Context, uid string) (notification.Channel, bool, error) {
	list, err := d.Client.Resource(ChannelResource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return notification.Channel{}, false, fmt.Errorf("list channels: %w", err)
	}
	for index := range list.Items {
		if string(list.Items[index].GetUID()) != uid {
			continue
		}
		channel, err := channelOf(&list.Items[index])
		if err != nil {
			return notification.Channel{}, false, err
		}
		return channel, true, nil
	}
	return notification.Channel{}, false, nil
}

// RecentEvents reads the run kernel's recent events one namespace at a time
// (KOSD-C-64). The backend's read grant is per approved namespace and carries
// no cluster-wide list, so the adapter asks only for the namespaces the round
// named and never falls back to listing the whole cluster (KOSD-C-118). A
// namespace outside that grant is refused by the API; the refusal is skipped
// here because the subscription's own state read reports the missing
// authorization, and a single unapproved namespace must not stop the others.
func (d *DynamicReader) RecentEvents(ctx context.Context, namespaces []string) ([]notification.Event, error) {
	events := make([]notification.Event, 0)
	seen := make(map[string]bool)
	for _, namespace := range namespaces {
		list, err := d.Client.Resource(EventResource).Namespace(namespace).List(ctx, metav1.ListOptions{})
		if apierrors.IsForbidden(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("list events in %s: %w", namespace, err)
		}
		for index := range list.Items {
			event, ok, err := eventOf(&list.Items[index])
			if err != nil {
				return nil, err
			}
			if ok && !seen[event.UID] {
				seen[event.UID] = true
				events = append(events, event)
			}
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

// ObjectState reads the observed conditions of one source object
// (NOTIFY-C-2). A deleted object reads as not found rather than an error.
func (d *DynamicReader) ObjectState(ctx context.Context, ref notification.ObjectRef) (notification.ObjectState, bool, error) {
	resource, err := d.sourceResource(ref)
	if err != nil {
		return notification.ObjectState{}, false, err
	}
	object, err := d.Client.Resource(resource).Namespace(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return notification.ObjectState{}, false, nil
	}
	if err != nil {
		return notification.ObjectState{}, false, fmt.Errorf("read the state of %s: %w", ref, err)
	}
	return objectStateOf(object, ref)
}

// Records lists the delivery records of one target (NOTIFY-C-3).
func (d *DynamicReader) Records(ctx context.Context, query notification.RecordQuery) ([]notification.Record, error) {
	list, err := d.Client.Resource(DeliveryRecordResource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list delivery records: %w", err)
	}
	records := make([]notification.Record, 0)
	for index := range list.Items {
		record, err := recordOf(&list.Items[index])
		if err != nil {
			return nil, err
		}
		if !recordMatchesQuery(record, query) {
			continue
		}
		records = append(records, record)
	}
	sort.Slice(records, func(left, right int) bool { return records[left].Name < records[right].Name })
	return records, nil
}

// CreateRecord writes one attempt's record natively, including the
// controller-internal annotations that carry the frozen targets and attempt
// phase. It returns the created object with its resourceVersion so the
// controller can conditionally claim the attempt before sending (NOTIFY-C-3).
// A name already stored is the same attempt read again, not a second delivery.
func (d *DynamicReader) CreateRecord(ctx context.Context, record notification.Record) (notification.Record, error) {
	spec, err := specMap(record.Spec)
	if err != nil {
		return record, fmt.Errorf("encode delivery record %s: %w", record.Name, err)
	}
	object := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindDeliveryRecord,
		"metadata":   map[string]any{"name": record.Name},
		"spec":       spec,
	}}
	if len(record.Annotations) > 0 {
		object.SetAnnotations(record.Annotations)
	}
	created, err := d.Client.Resource(DeliveryRecordResource).Create(ctx, object, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return record, notification.ErrRecordExists
		}
		return record, fmt.Errorf("create delivery record %s: %w", record.Name, err)
	}
	stored, err := recordOf(created)
	if err != nil {
		return record, err
	}
	return stored, nil
}

// UpdateRecord conditionally updates one attempt record the controller already
// persisted (NOTIFY-C-2, NOTIFY-C-3). The update keeps existing metadata
// annotations, submits the caller's resourceVersion, and maps an API conflict
// to ErrRecordConflict so a stale controller cannot overwrite or claim the
// attempt.
func (d *DynamicReader) UpdateRecord(ctx context.Context, record notification.Record) (notification.Record, error) {
	if record.ResourceVersion == "" {
		return record, fmt.Errorf("update delivery record %s: %w", record.Name, notification.ErrRecordConflict)
	}
	object, err := d.Client.Resource(DeliveryRecordResource).Get(ctx, record.Name, metav1.GetOptions{})
	if err != nil {
		return record, fmt.Errorf("read delivery record %s: %w", record.Name, err)
	}
	spec, err := specMap(record.Spec)
	if err != nil {
		return record, fmt.Errorf("encode delivery record %s: %w", record.Name, err)
	}
	annotations := object.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	for key, value := range record.Annotations {
		annotations[key] = value
	}
	object.SetAnnotations(annotations)
	object.SetResourceVersion(record.ResourceVersion)
	object.Object["spec"] = spec
	updated, err := d.Client.Resource(DeliveryRecordResource).Update(ctx, object, metav1.UpdateOptions{})
	if err != nil {
		if apierrors.IsConflict(err) {
			return record, notification.ErrRecordConflict
		}
		return record, fmt.Errorf("update delivery record %s: %w", record.Name, err)
	}
	stored, err := recordOf(updated)
	if err != nil {
		return record, err
	}
	return stored, nil
}

// recordMatchesQuery applies every non-zero criterion of one record query
// (NOTIFY-C-2, NOTIFY-C-3).
func recordMatchesQuery(record notification.Record, query notification.RecordQuery) bool {
	spec := record.Spec
	if query.TriggerUID != "" && spec.TriggerUID != query.TriggerUID {
		return false
	}
	if query.SourceEventUID != "" && spec.SourceEventUID != query.SourceEventUID {
		return false
	}
	if query.ChannelUID != "" && spec.ChannelUID != query.ChannelUID {
		return false
	}
	if query.Channel != "" && spec.Channel != query.Channel {
		return false
	}
	if query.SubscriptionUID != "" && spec.SubscriptionUID != query.SubscriptionUID {
		return false
	}
	if query.Subscription != "" && spec.Subscription != query.Subscription {
		return false
	}
	if (query.Source != notification.ObjectRef{}) && spec.Source != query.Source {
		return false
	}
	return true
}

// sourceResource resolves the resource of one observed source object.
func (d *DynamicReader) sourceResource(ref notification.ObjectRef) (schema.GroupVersionResource, error) {
	// A source's group may be written as the group or as the apiVersion it was
	// read from, so both forms must resolve to the same resource instead of
	// failing on the versioned spelling (NOTIFY-C-1, NOTIFY-C-2).
	group := sourceGroup(ref.APIGroup)
	candidates := []schema.GroupKind{{Group: group, Kind: ref.Kind}}
	if ref.Kind == notification.KindApplication {
		// The product names an Application by the core group; the kind is
		// served in the KOS group, so an absent or kernel group resolves there.
		candidates = append(candidates,
			schema.GroupKind{Group: applicationGroup, Kind: ref.Kind},
			schema.GroupKind{Group: "", Kind: ref.Kind})
	}
	if d.Mapper != nil {
		for _, candidate := range candidates {
			if mapping, err := d.Mapper.RESTMapping(candidate); err == nil {
				return mapping.Resource, nil
			}
		}
	}
	if ref.Kind == notification.KindApplication && (group == "" || group == applicationGroup) {
		return schema.GroupVersionResource{Group: applicationGroup, Version: "v1beta1", Resource: "applications"}, nil
	}
	return schema.GroupVersionResource{}, fmt.Errorf("notification backend: no resource for source %s", ref)
}

// sourceGroup reads the API group a declared source names: the field holds the
// group, but a writer that stored the apiVersion it was read from still names
// the same group, so the version suffix is not part of the lookup.
func sourceGroup(value string) string {
	if slash := strings.Index(value, "/"); slash >= 0 {
		return value[:slash]
	}
	return value
}

// subscriptionState projects one stored subscription.
func subscriptionState(object *unstructured.Unstructured) (notification.SubscriptionState, error) {
	spec, err := decodeSpec[notification.SubscriptionSpec](object)
	if err != nil {
		return notification.SubscriptionState{}, fmt.Errorf("decode subscription %s: %w", object.GetName(), err)
	}
	return notification.SubscriptionState{
		Name:      object.GetName(),
		UID:       string(object.GetUID()),
		Spec:      spec,
		CreatedAt: object.GetCreationTimestamp().Time,
	}, nil
}

// channelOf projects one stored channel and carries the native identity a
// credential request names.
func channelOf(object *unstructured.Unstructured) (notification.Channel, error) {
	var channel notification.Channel
	stored, _ := object.Object["spec"].(map[string]any)
	_, hasType := stored["type"]
	_, hasConfiguration := stored["configuration"]
	legacy := stored != nil && !hasType && !hasConfiguration
	if legacy {
		kind, _, _ := unstructured.NestedString(object.Object, "spec", "kind")
		endpoint, _, _ := unstructured.NestedString(object.Object, "spec", "endpoint")
		channel = notification.ProjectLegacyChannel(object.GetName(), kind, endpoint, false)
	} else {
		spec, err := decodeSpec[notification.ChannelSpec](object)
		if err != nil {
			return notification.Channel{}, fmt.Errorf("decode channel %s: %w", object.GetName(), err)
		}
		channel = notification.ProjectChannel(object.GetName(), spec, false)
	}
	channel.UID = string(object.GetUID())
	channel.ConfigVersion = channelConfigVersion(object)
	return channel, nil
}

// channelConfigVersion is NOTIFY-C-10's <generation>.<credentialRevision>:
// metadata.generation plus the control plane's projected credential revision
// annotation. Both halves are non-negative decimal integers.
func channelConfigVersion(object *unstructured.Unstructured) string {
	revision := object.GetAnnotations()[notification.CredentialRevisionAnnotation]
	if revision == "" {
		revision = "0"
	}
	return strconv.FormatInt(object.GetGeneration(), 10) + "." + revision
}

// eventOf projects one core event. Events without an involved object or a
// creationTimestamp cannot be dated by KOSD-C-79, so they are skipped. The
// event identity is metadata.uid; lastTimestamp, count and series never decide
// eligibility (NOTIFY-C-2).
func eventOf(object *unstructured.Unstructured) (notification.Event, bool, error) {
	uid := string(object.GetUID())
	creation := object.GetCreationTimestamp().Time
	if uid == "" || creation.IsZero() {
		return notification.Event{}, false, nil
	}
	involved, found, err := unstructured.NestedMap(object.Object, "involvedObject")
	if err != nil || !found {
		return notification.Event{}, false, err
	}
	kind, _, _ := unstructured.NestedString(involved, "kind")
	name, _, _ := unstructured.NestedString(involved, "name")
	if kind == "" || name == "" {
		return notification.Event{}, false, nil
	}
	sourceUID, _, _ := unstructured.NestedString(involved, "uid")
	apiVersion, _, _ := unstructured.NestedString(involved, "apiVersion")
	namespace, _, _ := unstructured.NestedString(involved, "namespace")
	group := apiGroup(apiVersion)
	if group == applicationGroup && kind == notification.KindApplication {
		group = ""
	}
	reason, _, _ := unstructured.NestedString(object.Object, "reason")
	eventName := object.GetName()
	if eventNamespace := object.GetNamespace(); eventNamespace != "" {
		eventName = eventNamespace + "/" + eventName
	}
	return notification.Event{
		UID:             uid,
		ResourceVersion: object.GetResourceVersion(),
		Name:            eventName,
		Source: notification.ObjectRef{
			APIGroup: group, Kind: kind, Namespace: namespace, Name: name,
		},
		SourceUID:         sourceUID,
		Reason:            reason,
		CreationTimestamp: creation,
	}, true, nil
}

// objectStateOf projects one object's status conditions.
func objectStateOf(object *unstructured.Unstructured, ref notification.ObjectRef) (notification.ObjectState, bool, error) {
	type condition struct {
		Type               string `json:"type"`
		Status             string `json:"status"`
		Reason             string `json:"reason"`
		LastTransitionTime string `json:"lastTransitionTime"`
	}
	var stored struct {
		Conditions []condition `json:"conditions"`
	}
	if status, found, err := unstructured.NestedMap(object.Object, "status"); err != nil {
		return notification.ObjectState{}, false, err
	} else if found {
		encoded, err := json.Marshal(status)
		if err != nil {
			return notification.ObjectState{}, false, err
		}
		if err := json.Unmarshal(encoded, &stored); err != nil {
			return notification.ObjectState{}, false, fmt.Errorf("decode the state of %s: %w", ref, err)
		}
	}
	state := notification.ObjectState{
		Ref: ref, UID: string(object.GetUID()),
		Conditions: make([]notification.Condition, 0, len(stored.Conditions)),
	}
	for _, item := range stored.Conditions {
		transition, err := parseTime(item.LastTransitionTime)
		if err != nil {
			continue
		}
		state.Conditions = append(state.Conditions, notification.Condition{
			Type: item.Type, Status: item.Status, Reason: item.Reason, LastTransitionTime: transition,
		})
	}
	return state, true, nil
}

// recordOf projects one stored delivery record.
func recordOf(object *unstructured.Unstructured) (notification.Record, error) {
	spec, err := decodeSpec[notification.RecordSpec](object)
	if err != nil {
		return notification.Record{}, fmt.Errorf("decode delivery record %s: %w", object.GetName(), err)
	}
	annotations := object.GetAnnotations()
	if annotations != nil {
		annotations = maps.Clone(annotations)
	}
	return notification.Record{
		Name:            object.GetName(),
		Spec:            spec,
		ResourceVersion: object.GetResourceVersion(),
		Annotations:     annotations,
	}, nil
}

// decodeSpec decodes one object's spec into the product type.
func decodeSpec[T any](object *unstructured.Unstructured) (T, error) {
	var spec T
	stored, found := object.Object["spec"]
	if !found {
		return spec, nil
	}
	encoded, err := json.Marshal(stored)
	if err != nil {
		return spec, err
	}
	if err := json.Unmarshal(encoded, &spec); err != nil {
		return spec, err
	}
	return spec, nil
}

// specMap renders one product spec as the unstructured object field.
func specMap(value any) (map[string]any, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	decoded := map[string]any{}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

// apiGroup reads the group of an apiVersion.
func apiGroup(apiVersion string) string {
	if slash := strings.Index(apiVersion, "/"); slash >= 0 {
		return apiVersion[:slash]
	}
	return ""
}

// parseTime reads one RFC 3339 timestamp; an empty or malformed value reads as
// the zero time.
func parseTime(value string) (time.Time, error) {
	if strings.TrimSpace(value) == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339, value)
}
