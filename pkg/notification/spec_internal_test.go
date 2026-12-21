package notification

import (
	"errors"
	"strings"
	"testing"
)

// TestChannelSchema__accepts_only_the_closed_webhook_shape verifies NOTIFY-C-1's
// closed schema and refusal codes.
func TestChannelSchema__accepts_only_the_closed_webhook_shape(t *testing.T) {
	valid := []string{
		`{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos"}}`,
		`{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test:443/kos"}}`,
		`{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos","bearerToken":"abc_DEF-123.~+/=="}}`,
		`{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos","bearerToken":null}}`,
	}
	for _, raw := range valid {
		spec, err := DecodeChannelSpec([]byte(raw))
		if err != nil {
			t.Errorf("valid channel %s was refused: %v", raw, err)
			continue
		}
		if stored := spec.Stored(); stored.Configuration.BearerToken.State() != TokenOmitted {
			t.Errorf("stored spec keeps a bearerToken: %+v", stored)
		}
	}

	refusals := []struct {
		name  string
		raw   string
		code  string
		field string
	}{
		{name: "unsupported type", raw: `{"type":"email","configuration":{}}`, code: CodeChannelTypeUnsupported, field: "spec.type"},
		{name: "missing type", raw: `{"configuration":{"endpoint":"https://hooks.example.test/kos"}}`, code: CodeChannelFieldRequired, field: "spec.type"},
		{name: "type not string", raw: `{"type":7,"configuration":{}}`, code: CodeChannelFieldInvalid, field: "spec.type"},
		{name: "unknown top field", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos"},"kind":"webhook"}`, code: CodeChannelFieldUnknown, field: "spec.kind"},
		{name: "missing configuration", raw: `{"type":"webhook"}`, code: CodeChannelFieldRequired, field: "spec.configuration"},
		{name: "configuration not object", raw: `{"type":"webhook","configuration":null}`, code: CodeChannelFieldInvalid, field: "spec.configuration"},
		{name: "unknown configuration field", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos","token":"x"}}`, code: CodeChannelFieldUnknown, field: "spec.configuration.token"},
		{name: "missing endpoint", raw: `{"type":"webhook","configuration":{}}`, code: CodeChannelFieldRequired, field: "spec.configuration.endpoint"},
		{name: "empty endpoint", raw: `{"type":"webhook","configuration":{"endpoint":""}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "endpoint not string", raw: `{"type":"webhook","configuration":{"endpoint":7}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "token wrong type", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos","bearerToken":7}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.bearerToken"},
		{name: "http endpoint", raw: `{"type":"webhook","configuration":{"endpoint":"http://hooks.example.test/kos"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "ip literal", raw: `{"type":"webhook","configuration":{"endpoint":"https://192.0.2.10/kos"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "non 443 port", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test:8443/kos"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "trailing dot", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test./kos"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "single label host", raw: `{"type":"webhook","configuration":{"endpoint":"https://localhost/kos"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "userinfo", raw: `{"type":"webhook","configuration":{"endpoint":"https://user:pass@hooks.example.test/kos"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "query", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos?a=1"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "fragment", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos#x"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "whitespace", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/ko s"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "malformed escape", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/%zz"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "token as path", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/tok-1","bearerToken":"tok-1"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "encoded token as path", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/%74ok-1/send","bearerToken":"tok-1"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.endpoint"},
		{name: "short token", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos","bearerToken":"="}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.bearerToken"},
		{name: "token bad char", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos","bearerToken":"a b"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.bearerToken"},
		{name: "token padding middle", raw: `{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/kos","bearerToken":"a=b"}}`, code: CodeChannelFieldInvalid, field: "spec.configuration.bearerToken"},
	}
	for _, refusal := range refusals {
		t.Run(refusal.name, func(t *testing.T) {
			_, err := DecodeChannelSpec([]byte(refusal.raw))
			var rejection *Rejection
			if !errors.As(err, &rejection) {
				t.Fatalf("DecodeChannelSpec(%s) = %v, want a rejection", refusal.raw, err)
			}
			if rejection.Code != refusal.code {
				t.Errorf("code = %q, want %q (%v)", rejection.Code, refusal.code, rejection)
			}
			if rejection.Field != refusal.field {
				t.Errorf("field = %q, want %q", rejection.Field, refusal.field)
			}
			if strings.TrimSpace(rejection.Reason) == "" {
				t.Errorf("rejection carries no reason")
			}
		})
	}
}

// TestChannelSchema__refuses_unsupported_type_before_configuration verifies the
// documented precedence (NOTIFY-C-1).
func TestChannelSchema__refuses_unsupported_type_before_configuration(t *testing.T) {
	_, err := DecodeChannelSpec([]byte(`{"type":"email","configuration":{"endpoint":"not-a-url","extra":1}}`))
	var rejection *Rejection
	if !errors.As(err, &rejection) || rejection.Code != CodeChannelTypeUnsupported {
		t.Fatalf("DecodeChannelSpec = %v, want channel_type_unsupported", err)
	}
}

// TestChannelSchema__validate_accepts_boundary_values checks the bounds and
// the token/path combination on a directly constructed spec (NOTIFY-C-1).
func TestChannelSchema__validate_accepts_boundary_values(t *testing.T) {
	label := strings.Repeat("a", 63)
	host := label + "." + label + "." + label + "." + strings.Repeat("b", 61)
	if len(host) != 253 {
		t.Fatalf("test host length is %d", len(host))
	}
	spec := ChannelSpec{
		Type: ChannelTypeWebhook,
		Configuration: ChannelConfiguration{
			Endpoint:    "https://" + host + "/notify/ok",
			BearerToken: SetBearerToken("tok-1"),
		},
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("a 253-byte host was refused: %v", err)
	}
	if err := (ChannelSpec{Type: ChannelTypeWebhook, Configuration: ChannelConfiguration{
		Endpoint: "https://hooks.example.test/kos/%74ok-1", BearerToken: SetBearerToken("tok-1"),
	}}).Validate(); err == nil {
		t.Fatalf("a decoded path segment equal to the token was accepted")
	}
	if err := (ChannelSpec{Type: ChannelTypeWebhook, Configuration: ChannelConfiguration{
		Endpoint: "https://hooks.example.test/kos",
	}}).Validate(); err != nil {
		t.Fatalf("a spec without a token was refused: %v", err)
	}
	if err := (ChannelSpec{}).Validate(); err == nil {
		t.Fatalf("a spec without a type was accepted")
	}
}

// TestSubscriptionTargetsAreReadable checks the target channel set a
// subscription names (NOTIFY-C-1): several channels are kept and an empty set
// is valid, while a repeated or blank channel is refused.
func TestSubscriptionTargetsAreReadable(t *testing.T) {
	spec := SubscriptionSpec{
		Source:   ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
		Reasons:  []string{"Failed"},
		Channels: []string{"hooks", "audit"},
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("a well-formed subscription was refused: %v", err)
	}
	if len(spec.Targets()) != 2 {
		t.Fatalf("the target channel set reads as %v", spec.Targets())
	}
	empty := spec
	empty.Channels = nil
	if err := empty.Validate(); err != nil {
		t.Fatalf("an empty target channel set was refused: %v", err)
	}
	if targets := ProjectSubscription("empty", empty).Channels; targets == nil || len(targets) != 0 {
		t.Fatalf("an empty target channel set reads as %v, want empty", targets)
	}
	repeated := spec
	repeated.Channels = []string{"hooks", "hooks"}
	if err := repeated.Validate(); err == nil {
		t.Fatalf("a subscription naming a channel twice was accepted")
	}
	blank := spec
	blank.Channels = []string{""}
	if err := blank.Validate(); err == nil {
		t.Fatalf("a subscription naming an empty channel was accepted")
	}
	noSource := spec
	noSource.Source = ObjectRef{}
	if err := noSource.Validate(); err == nil {
		t.Fatalf("a subscription without a source object was accepted")
	}
}

// TestNoUserRoleWritesTheRecord checks the declared write permissions the
// product's write path applies (NOTIFY-C-3, KOSD-C-59).
func TestNoUserRoleWritesTheRecord(t *testing.T) {
	for _, role := range []Role{RoleOwner, RoleMember, RoleGuest} {
		err := AllowWrite(KindDeliveryRecord, role)
		rejection := &Rejection{}
		if !errors.As(err, &rejection) || rejection.Code != CodeForbidden {
			t.Errorf("%s could write a delivery record: %v", role, err)
		}
	}
	if err := AllowWrite(KindChannel, RoleOwner); err != nil {
		t.Errorf("the Owner cannot write a channel: %v", err)
	}
	if err := AllowWrite(KindChannel, RoleMember); err == nil {
		t.Errorf("a Member can write a channel")
	}
	if err := AllowWrite("Widget", RoleOwner); err == nil {
		t.Errorf("an undeclared class is writable")
	}
}

// TestMatchesSource__treats_a_versioned_group_as_the_same_source pins the
// reference canonical form (NOTIFY-C-2).
func TestMatchesSource__treats_a_versioned_group_as_the_same_source(t *testing.T) {
	declared := ObjectRef{
		APIGroup: SourceGroup + "/v1beta1", Kind: KindApplication,
		Namespace: "apps", Name: "shop",
	}
	observed := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}
	if !matchesSource(declared, observed) {
		t.Fatalf("a versioned group did not match its own source: %+v vs %+v", declared, observed)
	}
	other := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "blog"}
	if matchesSource(declared, other) {
		t.Fatalf("a different object matched: %+v vs %+v", declared, other)
	}
}

// TestConfigVersion__accepts_only_two_decimal_halves checks NOTIFY-C-10's
// version shape.
func TestConfigVersion__accepts_only_two_decimal_halves(t *testing.T) {
	for _, valid := range []string{"0.0", "1.0", "17.23", "100.0"} {
		if !ValidConfigVersion(valid) {
			t.Errorf("%q was refused", valid)
		}
	}
	for _, invalid := range []string{"", "1", "1.2.3", "01.2", "1.02", "1.:2", "-1.2", "1.2 "} {
		if ValidConfigVersion(invalid) {
			t.Errorf("%q was accepted", invalid)
		}
	}
}
