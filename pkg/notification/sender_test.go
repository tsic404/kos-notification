package notification_test

// Cover the webhook adapter at its transport boundary: the controller's sender
// seam is exercised by the migrated cases, and this file holds the HTTP shape
// it produces (NOTIFY-C-4, NOTIFY-C-11).

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// roundTripFunc adapts one function to http.RoundTripper.
type roundTripFunc func(*http.Request) (*http.Response, error)

// RoundTrip runs the scripted exchange.
func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// TestWebhook__Send_posts_the_message_with_the_channel_secret verifies the
// adapter posts the trigger to the channel endpoint with the channel's secret
// and accepts a 2xx answer (NOTIFY-C-4, NOTIFY-C-11).
func TestWebhook__Send_posts_the_message_with_the_channel_secret(t *testing.T) {
	var (
		gotURL     string
		gotMethod  string
		gotAuth    string
		gotType    string
		gotMessage notification.Message
	)
	webhook := notification.Webhook{Client: &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		gotURL = request.URL.String()
		gotMethod = request.Method
		gotAuth = request.Header.Get("Authorization")
		gotType = request.Header.Get("Content-Type")
		if err := json.NewDecoder(request.Body).Decode(&gotMessage); err != nil {
			t.Errorf("decode the posted message: %v", err)
		}
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     http.Header{},
		}, nil
	})}}
	at := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	message := notification.Message{
		Subscription: "apps",
		Channel:      "hooks",
		Source:       notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
		Kind:         notification.TriggerKindEvent,
		Reason:       "Failed",
		At:           at,
	}
	if err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", message); err != nil {
		t.Fatalf("Send = %v", err)
	}
	if gotURL != "https://hooks.example.test/kos" {
		t.Errorf("the request went to %q, want the channel's endpoint", gotURL)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("the request method is %q, want POST", gotMethod)
	}
	if gotAuth != "Bearer secret-1" {
		t.Errorf("the Authorization header is %q, want the channel's secret", gotAuth)
	}
	if gotType != "application/json" {
		t.Errorf("the Content-Type is %q, want application/json", gotType)
	}
	if gotMessage.Subscription != "apps" || gotMessage.Channel != "hooks" ||
		gotMessage.Reason != "Failed" || !gotMessage.At.Equal(at) {
		t.Errorf("the posted message reads %+v, want the trigger's identity", gotMessage)
	}
	if gotMessage.Source != message.Source || gotMessage.Kind != message.Kind {
		t.Errorf("the posted message reads source %+v kind %q, want %+v/%q",
			gotMessage.Source, gotMessage.Kind, message.Source, message.Kind)
	}
}

// TestWebhook__Send_rejects_a_non_2xx_answer verifies a refused answer is a
// failure carrying the channel's answer, not a silent success (NOTIFY-C-4).
func TestWebhook__Send_rejects_a_non_2xx_answer(t *testing.T) {
	webhook := notification.Webhook{Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusBadGateway,
			Status:     "502 Bad Gateway",
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     http.Header{},
		}, nil
	})}}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{})
	if err == nil {
		t.Fatal("Send accepted a 502 answer")
	}
	if !strings.Contains(err.Error(), "502") {
		t.Errorf("Send = %v, want the channel's answer in the failure", err)
	}
}

// TestWebhook__Send_returns_a_transport_failure verifies an unreachable channel
// is an error the record can carry, not a dropped delivery (NOTIFY-C-4).
func TestWebhook__Send_returns_a_transport_failure(t *testing.T) {
	unreachable := errors.New("dial tcp: connection refused")
	webhook := notification.Webhook{Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, unreachable
	})}}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{})
	if !errors.Is(err, unreachable) {
		t.Fatalf("Send = %v, want the transport failure", err)
	}
}
