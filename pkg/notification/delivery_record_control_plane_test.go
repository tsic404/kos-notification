package notification_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	kosdAccess "github.com/tsic404/kosd/pkg/access"
	kosdControlplane "github.com/tsic404/kosd/pkg/controlplane"
	kosdExtension "github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/reference"
	"github.com/tsic404/kosd/pkg/write"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// recordResource is the cluster resource of the record class.
var recordResource = schema.GroupVersionResource{
	Group: notification.APIGroup, Version: notification.ObjectVersion,
	Resource: notification.ResourceDeliveryRecord,
}

// TestDeliveryRecordWrites__are_refused_by_the_control_plane drives the real
// control-plane HTTP surface with the declaration the release package ships: an
// Owner create, a versioned rewrite and a versioned delete are refused at the
// class, and nothing appears, changes or disappears (NOTIFY-C-3, NOTIFY-C-9,
// KOSD-C-18, KOSD-C-59).
func TestDeliveryRecordWrites__are_refused_by_the_control_plane(t *testing.T) {
	component := installedDeliveryComponent(t)
	server, client := controlPlaneOver(t, component)
	handler := server.Handler()
	ctx := context.Background()

	stored := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
		"kind":       notification.KindDeliveryRecord,
		"metadata":   map[string]any{"name": "delivery-1-1", "resourceVersion": "7"},
		"spec":       map[string]any{"attempt": int64(1), "result": "delivered"},
	}}
	if _, err := client.Resource(recordResource).Create(ctx, stored, metav1.CreateOptions{}); err != nil {
		t.Fatalf("store the delivered record: %v", err)
	}

	// A valid create the Owner submits is judged by the declaration, not by a
	// route or body error: the class names no session writer.
	refusedWrite(t, handler, "the Owner create",
		http.MethodPost, "/api/v1/resources/"+notification.KindDeliveryRecord,
		map[string]any{
			"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
			"kind":       notification.KindDeliveryRecord,
			"metadata":   map[string]any{"name": "owner-probe"},
			"spec":       map[string]any{"attempt": int64(1), "result": "forged"},
		}, nil)

	// A rewrite of the stored record carries the current version and changes
	// the spec, so only the class rule can refuse it.
	refusedWrite(t, handler, "the Owner rewrite",
		http.MethodPut, "/api/v1/resources/"+notification.KindDeliveryRecord+"/delivery-1-1",
		map[string]any{
			"apiVersion": notification.APIGroup + "/" + notification.ObjectVersion,
			"kind":       notification.KindDeliveryRecord,
			"metadata":   map[string]any{"name": "delivery-1-1"},
			"spec":       map[string]any{"attempt": int64(2), "result": "tampered"},
		}, map[string]string{"If-Match": "7"})

	// A delete carries the current version for the same reason.
	refusedWrite(t, handler, "the Owner delete",
		http.MethodDelete, "/api/v1/resources/"+notification.KindDeliveryRecord+"/delivery-1-1?apiVersion="+
			url.QueryEscape(notification.APIGroup+"/"+notification.ObjectVersion), nil,
		map[string]string{"If-Match": "7"})

	// The refusals leave no side effect: the probe was never created, and the
	// stored record keeps its spec and its identity.
	if _, found := readRecord(t, client, "owner-probe"); found {
		t.Errorf("the refused create left the record owner-probe behind")
	}
	record, found := readRecord(t, client, "delivery-1-1")
	if !found {
		t.Fatalf("the refused delete removed the stored record")
	}
	if result, _, _ := unstructured.NestedString(record.Object, "spec", "result"); result != "delivered" {
		t.Errorf("the stored record now reads spec.result %q; the refused rewrite changed it", result)
	}
	if version := record.GetResourceVersion(); version != "7" {
		t.Errorf("the stored record now carries version %q, want the untouched 7", version)
	}
}

// controlPlaneOver builds the real control plane over the packaged declaration:
// the same class lookup, the same write decision and the same HTTP handlers an
// installation serves, with the identity seam fixed to the global Owner.
func controlPlaneOver(t *testing.T, component kosdExtension.InstalledComponent) (*kosdControlplane.Server, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	policy := &kosdAccess.Policy{Extensions: declarationRoles{component: component}}
	server, err := kosdControlplane.New(kosdControlplane.Config{
		Dynamic:          client,
		Extensions:       servedClasses{component: component},
		Authorizer:       ownerSession{policy: policy},
		OperationTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("build the control plane over the packaged declaration: %v", err)
	}
	t.Cleanup(server.Close)
	return server, client
}

// servedClasses adapts the loaded declaration to the control plane's class
// lookup, so the server serves exactly the classes an installation loads.
type servedClasses struct {
	component kosdExtension.InstalledComponent
}

// ObjectClass implements controlplane.ExtensionKinds.
func (s servedClasses) ObjectClass(group, kind string) (kosdControlplane.ExtensionObjectClass, bool) {
	class, ok := s.component.Class(group, kind)
	if !ok {
		return kosdControlplane.ExtensionObjectClass{}, false
	}
	references := make([]reference.Reference, len(class.References))
	for index, declared := range class.References {
		references[index] = reference.Reference{Path: declared.Path, Group: declared.Group, Kind: declared.Kind}
	}
	return kosdControlplane.ExtensionObjectClass{
		Versions:   class.Versions,
		Resource:   class.Resource,
		Namespaced: class.Namespaced,
		References: references,
	}, true
}

// ownerSession is the control plane's identity seam with the session fixed to
// the global Owner, the role that must not write a delivery record.
type ownerSession struct {
	policy *kosdAccess.Policy
}

// Decide implements controlplane.Authorizer.
func (o ownerSession) Decide(ctx context.Context, request kosdControlplane.Request) (kosdControlplane.Grant, error) {
	return o.policy.Decide(ctx, kosdAccess.Session{Username: "owner", Role: write.RoleOwner}, request)
}

// refusedWrite submits one write and requires the class-level refusal: 403 with
// the stable permission code, judged at authorization, no side effect reported.
func refusedWrite(t *testing.T, handler http.Handler, verb, method, path string, body map[string]any, headers map[string]string) {
	t.Helper()
	var payload []byte
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode the %s request: %v", verb, err)
		}
		payload = encoded
	}
	request := httptest.NewRequest(method, path, bytes.NewReader(payload))
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusForbidden {
		t.Fatalf("%s answered %d (%s), want 403 permission_denied", verb, recorder.Code, recorder.Body.String())
	}
	var envelope struct {
		Error struct {
			Code        string `json:"code"`
			Stage       string `json:"stage"`
			SideEffects string `json:"sideEffects"`
		} `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode the %s refusal: %v", verb, err)
	}
	if envelope.Error.Code != kosdControlplane.CodePermissionDenied {
		t.Errorf("%s answered code %q, want %q", verb, envelope.Error.Code, kosdControlplane.CodePermissionDenied)
	}
	if envelope.Error.Stage != string(kosdControlplane.StageAuthorize) {
		t.Errorf("%s failed at stage %q, want %q", verb, envelope.Error.Stage, kosdControlplane.StageAuthorize)
	}
	if envelope.Error.SideEffects != string(kosdControlplane.SideEffectsNone) {
		t.Errorf("%s reported side effects %q, want none", verb, envelope.Error.SideEffects)
	}
}

// readRecord returns one stored record and whether the cluster holds it.
func readRecord(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) (*unstructured.Unstructured, bool) {
	t.Helper()
	record, err := client.Resource(recordResource).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("read the record %s: %v", name, err)
	}
	return record, true
}
