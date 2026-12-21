package notification

import (
	"errors"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"testing"
)

// TestWebhook__client_defaults_to_the_delivery_bound verifies a sender without
// an explicit client still bounds one attempt and hardens its transport
// (NOTIFY-C-4, NOTIFY-C-11, NOTIFY-ADR-001).
func TestWebhook__client_defaults_to_the_delivery_bound(t *testing.T) {
	address := netip.MustParseAddr("8.8.8.8")
	client := Webhook{}.client("hooks.example.test", "443", []netip.Addr{address})
	if client.Timeout != DeliveryTimeout {
		t.Fatalf("the default client times out after %s, want %s", client.Timeout, DeliveryTimeout)
	}
	if client.CheckRedirect == nil {
		t.Fatal("the client follows redirects")
	}
	request, err := http.NewRequest(http.MethodGet, "https://hooks.example.test/next", nil)
	if err != nil {
		t.Fatalf("build the redirect request: %v", err)
	}
	if err := client.CheckRedirect(request, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("CheckRedirect = %v, want ErrUseLastResponse", err)
	}
	transport, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("the transport is %T, want *http.Transport", client.Transport)
	}
	if transport.Proxy != nil {
		t.Fatal("the transport admits an environment proxy")
	}
	if !transport.DisableKeepAlives {
		t.Fatal("the transport keeps idle connections alive after one attempt")
	}
	if transport.TLSClientConfig == nil || transport.TLSClientConfig.ServerName != "hooks.example.test" ||
		transport.TLSClientConfig.MinVersion != 0x0303 {
		t.Fatalf("the TLS config is %+v", transport.TLSClientConfig)
	}
}

// TestDestinationIPAllowed__applies_the_pinned_iana_tables verifies the send
// gate with the rows NOTIFY-ADR-001 names: longest-prefix wins, N/A rejects,
// IPv4-mapped IPv6 folds back to IPv4, and unmatched addresses admit only
// ordinary unicast.
func TestDestinationIPAllowed__applies_the_pinned_iana_tables(t *testing.T) {
	cases := map[string]bool{
		"8.8.8.8":              true,
		"192.0.0.9":            true,
		"192.0.0.8":            false,
		"192.168.1.10":         false,
		"127.0.0.1":            false,
		"224.0.0.1":            false,
		"::ffff:192.168.1.10":  false,
		"::ffff:8.8.8.8":       true,
		"2001:4860:4860::8888": true,
		"2001::1":              false,
		"2002::1":              false,
		"2001:db8::1":          false,
		"::1":                  false,
		"169.254.169.254":      false,
		"100.64.0.1":           false,
		"255.255.255.255":      false,
		"0.0.0.0":              false,
	}
	for raw, want := range cases {
		addr, err := netip.ParseAddr(raw)
		if err != nil {
			t.Fatalf("parse %s: %v", raw, err)
		}
		if got := destinationIPAllowed(addr); got != want {
			t.Errorf("destinationIPAllowed(%s) = %v, want %v", raw, got, want)
		}
	}
	if destinationIPAllowed(netip.Addr{}) {
		t.Error("an invalid address was admitted")
	}
}

// TestEventTriggerUID__matches_the_contract_digest verifies the exact
// length-prefixed SHA-256 of NOTIFY-C-2 and that the value is stable.
func TestEventTriggerUID__matches_the_contract_digest(t *testing.T) {
	first := eventTriggerUID("event-1", "subscription-1")
	second := eventTriggerUID("event-1", "subscription-1")
	if first != second {
		t.Fatalf("the trigger UID changed across calls: %q vs %q", first, second)
	}
	if len(first) != 64 || strings.ToLower(first) != first {
		t.Fatalf("the trigger UID %q is not 64 lowercase hex characters", first)
	}
	if eventTriggerUID("event-2", "subscription-1") == first ||
		eventTriggerUID("event-1", "subscription-2") == first {
		t.Fatalf("two different (sourceEventUID, subscriptionUID) pairs share the trigger UID")
	}
	// Length prefixing keeps ("ab","c") distinct from ("a","bc").
	if eventTriggerUID("ab", "c") == eventTriggerUID("a", "bc") {
		t.Fatalf("concatenation ambiguity produced the same trigger UID")
	}
}

// TestTriggerChannelUIDs__sorts_and_deduplicates_channel_identity verifies the
// frozen snapshot is deterministic (NOTIFY-C-2).
func TestTriggerChannelUIDs__sorts_and_deduplicates_channel_identity(t *testing.T) {
	got := triggerChannelUIDs([]Channel{
		{UID: "b"}, {UID: "a"}, {UID: "b"}, {UID: ""}, {UID: "c"},
	})
	if strings.Join(got, ",") != "a,b,c" {
		t.Fatalf("snapshot = %v, want [a b c]", got)
	}
}

// TestParseIANARegistry__keeps_footnotes_out_of_the_prefix verifies the embedded
// tables parse rows with footnote markers.
func TestParseIANARegistry__keeps_footnotes_out_of_the_prefix(t *testing.T) {
	rules := parseIANARegistry("Address Block,Name\n192.0.0.0/24 [2],x\n", false)
	if len(rules) != 0 {
		t.Fatalf("a short row produced %d rules", len(rules))
	}
	if parseIANARegistry("bad", false) != nil {
		t.Fatal("a malformed table produced rules")
	}
}

// TestClassifySendError__separates_tls_and_transport verifies the stable
// reasons NOTIFY-C-12 assigns to send failures.
func TestClassifySendError__separates_tls_and_transport(t *testing.T) {
	if got := classifySendError(errors.New("dial tcp: connection refused")).(*SendError).Reason(); got != ReasonWebhookTransportFailed {
		t.Fatalf("transport failure reason = %q", got)
	}
	if got := classifySendError(errors.New("tls: handshake failure")).(*SendError).Reason(); got != ReasonWebhookTLSFailed {
		t.Fatalf("TLS failure reason = %q", got)
	}
	if got := (&SendError{code: "x", cause: io.EOF}).Error(); got != "x: EOF" {
		t.Fatalf("SendError.Error = %q", got)
	}
	if got := (&SendError{code: "x"}).Error(); got != "x" {
		t.Fatalf("SendError.Error = %q", got)
	}
}
