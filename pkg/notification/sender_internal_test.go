package notification

import "testing"

// TestWebhook__client_defaults_to_the_delivery_bound verifies a sender without
// an explicit client still bounds one attempt (NOTIFY-C-4).
func TestWebhook__client_defaults_to_the_delivery_bound(t *testing.T) {
	client := Webhook{}.client()
	if client.Timeout != DeliveryTimeout {
		t.Fatalf("the default client times out after %s, want %s", client.Timeout, DeliveryTimeout)
	}
}
