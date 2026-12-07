package backend

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// TestReadyzReportsAcceptance verifies GET /readyz's two answers without a
// business write (KOSD-C-109).
func TestReadyzReportsAcceptance(t *testing.T) {
	rounder := &roundRecorder{}
	server := newBareServer(rounder)

	server.ready.Store(true)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusNoContent {
		t.Fatalf("readyz answered %d while accepting rounds, want 204", response.Code)
	}
	if rounder.Calls() != 0 {
		t.Fatalf("readyz ran %d delivery rounds", rounder.Calls())
	}

	server.stopping.Store(true)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz answered %d while stopping, want 503", response.Code)
	}
	if code := responseCode(t, response); code != CodeReconcileUnavailable {
		t.Errorf("stopping readyz code is %q, want %q", code, CodeReconcileUnavailable)
	}

	server.stopping.Store(false)
	server.ready.Store(false)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz answered %d before it is configured, want 503", response.Code)
	}
}

// TestReconcileRunsInScopeRounds verifies every resource the delivery
// controller observes or writes is accepted, and one round runs per trigger
// (KOSD-C-109).
func TestReconcileRunsInScopeRounds(t *testing.T) {
	rounder := &roundRecorder{}
	server := newBareServer(rounder)
	server.ready.Store(true)

	inScope := []ReconcileRequest{
		{Group: notification.APIGroup, Resource: notification.ResourceDeliveryRecord, Name: "delivery-1-2"},
		{Group: notification.APIGroup, Resource: notification.ResourceChannel, Name: "hooks"},
		{Group: notification.APIGroup, Resource: notification.ResourceSubscription, Name: "apps"},
		{Group: "", Resource: "events", Namespace: "apps", Name: "shop.1"},
	}
	for _, request := range inScope {
		response := postReconcile(t, server, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("%s/%s answered %d, want 204: %s", request.Group, request.Resource, response.Code, response.Body.String())
		}
	}
	if calls := rounder.Calls(); calls != len(inScope) {
		t.Fatalf("the trigger endpoint ran %d rounds, want %d", calls, len(inScope))
	}
}

// TestReconcileRejectsOutOfScopeResources verifies the 403 boundary: a trigger
// for a resource the controller does not serve never runs a round
// (KOSD-C-109).
func TestReconcileRejectsOutOfScopeResources(t *testing.T) {
	rounder := &roundRecorder{}
	server := newBareServer(rounder)
	server.ready.Store(true)

	outOfScope := []ReconcileRequest{
		{Group: "", Resource: "pods", Name: "hooks"},
		{Group: "", Resource: "secrets", Name: "hook-credential"},
		{Group: notification.APIGroup, Resource: "configs", Name: "hooks"},
		{Group: "example.com", Resource: notification.ResourceChannel, Name: "hooks"},
		{Group: "kos.tsic.top", Resource: "applications", Name: "shop"},
	}
	for _, request := range outOfScope {
		response := postReconcile(t, server, request)
		if response.Code != http.StatusForbidden {
			t.Errorf("%s/%s answered %d, want 403", request.Group, request.Resource, response.Code)
		}
		if code := responseCode(t, response); code != CodeReconcileForbidden {
			t.Errorf("%s/%s failure code is %q, want %q", request.Group, request.Resource, code, CodeReconcileForbidden)
		}
	}
	if rounder.Calls() != 0 {
		t.Fatalf("an out-of-scope trigger ran %d rounds", rounder.Calls())
	}
}

// TestReconcileFailureAnswers verifies invalid input is 400, an incomplete
// round is retryable 503, and a stopping backend refuses before a round
// (KOSD-C-109).
func TestReconcileFailureAnswers(t *testing.T) {
	rounder := &roundRecorder{}
	server := newBareServer(rounder)
	server.ready.Store(true)

	for name, body := range map[string]string{
		"invalid json":         `{"group":`,
		"missing resource":     `{"group":"","resource":"","name":"x"}`,
		"missing name":         `{"group":"","resource":"events","name":""}`,
		"unknown field":        `{"group":"","resource":"events","name":"x","spec":{}}`,
		"content after object": `{"group":"","resource":"events","name":"x"} {}`,
	} {
		request := httptest.NewRequest(http.MethodPost, "/reconcile", strings.NewReader(body))
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest {
			t.Errorf("%s answered %d, want 400", name, response.Code)
		}
		if code := responseCode(t, response); code != CodeReconcileInvalid {
			t.Errorf("%s failure code is %q, want %q", name, code, CodeReconcileInvalid)
		}
	}
	if rounder.Calls() != 0 {
		t.Fatalf("an invalid trigger ran %d rounds", rounder.Calls())
	}

	rounder.err = errors.New("the source read failed")
	response := postReconcile(t, server, ReconcileRequest{Group: "", Resource: "events", Name: "shop.1"})
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("an incomplete round answered %d, want retryable 503", response.Code)
	}
	if code := responseCode(t, response); code != CodeReconcileUnavailable {
		t.Errorf("incomplete round code is %q, want %q", code, CodeReconcileUnavailable)
	}
	if rounder.Calls() != 1 {
		t.Fatalf("the failing trigger ran %d rounds, want 1", rounder.Calls())
	}

	rounder.err = nil
	server.stopping.Store(true)
	response = postReconcile(t, server, ReconcileRequest{Group: "", Resource: "events", Name: "shop.1"})
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("a stopping backend answered %d, want 503", response.Code)
	}
	if rounder.Calls() != 1 {
		t.Fatalf("a stopping backend ran %d rounds, want none", rounder.Calls()-1)
	}
}

// TestReconcileMethod verifies a non-POST trigger is refused.
func TestReconcileMethod(t *testing.T) {
	server := newBareServer(&roundRecorder{})
	server.ready.Store(true)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/reconcile", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /reconcile answered %d, want 405", response.Code)
	}
}

// postReconcile sends one trigger.
func postReconcile(t *testing.T, server *Server, request ReconcileRequest) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("encode the trigger: %v", err)
	}
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/reconcile", strings.NewReader(string(body))))
	return response
}

// responseCode reads the stable failure code.
func responseCode(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode the failure body %q: %v", response.Body.String(), err)
	}
	return body.Code
}
