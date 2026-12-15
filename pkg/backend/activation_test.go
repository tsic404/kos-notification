package backend

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// activationRunner records the observation boundaries the server applies.
type activationRunner struct {
	activations []time.Time
}

// Sync satisfies RoundRunner; the activation tests never run a round.
func (r *activationRunner) Sync(context.Context) (notification.Report, error) {
	return notification.Report{}, nil
}

// ActivateAt records one observation boundary.
func (r *activationRunner) ActivateAt(at time.Time) {
	r.activations = append(r.activations, at)
}

// TestServer__uses_the_dispatch_boundary_from_the_trigger_header checks the
// boundary the kernel actually reports: the trigger carries the instant its
// current dispatch interval began, and the server applies exactly that instant
// (KOSD-C-110, KOSD-C-111).
func TestServer__uses_the_dispatch_boundary_from_the_trigger_header(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	runner := &activationRunner{}
	server := &Server{rounder: runner}
	body := `{"group":"","resource":"events","namespace":"apps","name":"one"}`

	request := httptest.NewRequest(http.MethodPost, "/reconcile", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(DispatchSinceHeader, now.Format(time.RFC3339Nano))
	recorder := httptest.NewRecorder()
	server.handleReconcile(recorder, request)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
	if len(runner.activations) != 1 || !runner.activations[0].Equal(now) {
		t.Fatalf("activations = %v, want one boundary at %s", runner.activations, now)
	}

	invalid := httptest.NewRequest(http.MethodPost, "/reconcile", strings.NewReader(body))
	invalid.Header.Set("Content-Type", "application/json")
	invalid.Header.Set(DispatchSinceHeader, "not-a-timestamp")
	recorder = httptest.NewRecorder()
	server.handleReconcile(recorder, invalid)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("invalid boundary status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if len(runner.activations) != 1 {
		t.Fatalf("an unreadable boundary still activated: %v", runner.activations)
	}
}
