package backend

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// answerResponse builds one scripted answer with the cache directive the
// contract fixes.
func answerResponse(t *testing.T, answer map[string]any) *http.Response {
	t.Helper()
	encoded, err := json.Marshal(answer)
	if err != nil {
		t.Fatalf("encode the credential answer: %v", err)
	}
	resp := httpResponse(http.StatusOK, string(encoded))
	resp.Header.Set("Content-Type", "application/json")
	resp.Header.Set("Cache-Control", "no-store")
	return resp
}

// TestCredentialUse__posts_the_attempt_and_returns_the_echoed_credential
// verifies the request shape and that a checked answer is returned
// (KOSD-C-112, KOSD-C-113). The mTLS handshake itself is integration work.
func TestCredentialUse__posts_the_attempt_and_returns_the_echoed_credential(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	}
	var gotPath, gotMethod, gotContentType string
	received := CredentialUseRequest{}
	client := scriptedCredentialClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		gotPath = r.URL.Path
		gotMethod = r.Method
		gotContentType = r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Errorf("decode the credential request: %v", err)
		}
		return credentialResponse(t, request, "token-1"), nil
	}))

	result, err := client.Use(context.Background(), request)
	if err != nil {
		t.Fatalf("request the credential: %v", err)
	}
	if gotPath != CredentialUsePath {
		t.Errorf("credential request path is %q, want %q", gotPath, CredentialUsePath)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("credential request method is %q, want POST", gotMethod)
	}
	if gotContentType != "application/json" {
		t.Errorf("credential request content type is %q", gotContentType)
	}
	if received != request {
		t.Errorf("the control plane received %+v, want %+v", received, request)
	}
	if result.AttemptID != request.AttemptID || result.ChannelUID != request.ChannelUID ||
		result.ConfigVersion != request.ConfigVersion || result.Destination != request.Destination {
		t.Errorf("the credential result does not echo the request: %+v", result)
	}
	if result.ExpiresAt.IsZero() || !result.ExpiresAt.After(time.Now()) {
		t.Errorf("the credential result expires at %v", result.ExpiresAt)
	}
	var credential struct {
		BearerToken string `json:"bearerToken"`
	}
	if err := json.Unmarshal(result.Credential, &credential); err != nil || credential.BearerToken != "token-1" {
		t.Errorf("the credential object reads %s", result.Credential)
	}
}

// TestCredentialUse__refuses_an_answer_that_does_not_echo_the_attempt verifies
// every echoed field is checked before the send (KOSD-C-114).
func TestCredentialUse__refuses_an_answer_that_does_not_echo_the_attempt(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	}
	mutations := map[string]func(map[string]any){
		"attemptID":     func(answer map[string]any) { answer["attemptID"] = "another-attempt" },
		"channelUID":    func(answer map[string]any) { answer["channelUID"] = "another-channel" },
		"configVersion": func(answer map[string]any) { answer["configVersion"] = "43" },
		"destination":   func(answer map[string]any) { answer["destination"] = "https://elsewhere.example.test" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			client := scriptedCredentialClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				answer := credentialAnswer(request, "token-1")
				mutate(answer)
				return answerResponse(t, answer), nil
			}))
			_, err := client.Use(context.Background(), request)
			if code := credentialCode(t, err); code != CodeCredentialRequestInvalid {
				t.Fatalf("the %s mismatch reads %q, want %q", name, code, CodeCredentialRequestInvalid)
			}
		})
	}
}

// TestCredentialUse__maps_each_control_plane_refusal_to_its_code verifies the
// non-200 code mapping (KOSD-C-114).
func TestCredentialUse__maps_each_control_plane_refusal_to_its_code(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	}
	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{name: "forbidden", status: http.StatusForbidden, body: `{"code":"credential_use_forbidden"}`, want: CodeCredentialUseForbidden},
		{name: "invalid request", status: http.StatusBadRequest, body: `{"code":"credential_request_invalid"}`, want: CodeCredentialRequestInvalid},
		{name: "attempt closed", status: http.StatusConflict, body: `{"error":{"code":"credential_attempt_closed"}}`, want: CodeCredentialAttemptClosed},
		{name: "channel not deliverable", status: http.StatusConflict, body: `{"code":"credential_channel_not_deliverable"}`, want: CodeCredentialChannelNotDeliverable},
		{name: "target mismatch", status: http.StatusConflict, body: `{"code":"credential_target_mismatch"}`, want: CodeCredentialTargetMismatch},
		{name: "unknown conflict", status: http.StatusConflict, body: `{"code":"something_else"}`, want: CodeCredentialUseUnavailable},
		{name: "credential missing", status: http.StatusUnprocessableEntity, body: `{"code":"channel_credential_missing"}`, want: CodeChannelCredentialMissing},
		{name: "unprocessable without its code", status: http.StatusUnprocessableEntity, body: `{}`, want: CodeCredentialUseUnavailable},
		{name: "unprocessable with another code", status: http.StatusUnprocessableEntity, body: `{"code":"credential_request_invalid"}`, want: CodeCredentialUseUnavailable},
		{name: "unavailable", status: http.StatusServiceUnavailable, body: `{"code":"credential_use_unavailable"}`, want: CodeCredentialUseUnavailable},
		{name: "unexpected", status: http.StatusInternalServerError, body: `{"code":"internal"}`, want: CodeCredentialUseUnavailable},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client := scriptedCredentialClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				resp := httpResponse(test.status, test.body)
				resp.Header.Set("Content-Type", "application/json")
				return resp, nil
			}))
			_, err := client.Use(context.Background(), request)
			if code := credentialCode(t, err); code != test.want {
				t.Fatalf("status %d reads %q, want %q", test.status, code, test.want)
			}
			if strings.Contains(err.Error(), "attempt-secret") {
				t.Errorf("the failure carries a credential: %v", err)
			}
		})
	}
}

// TestCredentialUse__requires_the_standalone_no_store_directive verifies the
// Cache-Control answer must carry an independent no-store directive, parsed
// case-insensitively on commas rather than matched as a substring
// (KOSD-C-114).
func TestCredentialUse__requires_the_standalone_no_store_directive(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	}
	cases := []struct {
		name   string
		values []string
		accept bool
	}{
		{name: "bare directive", values: []string{"no-store"}, accept: true},
		{name: "case insensitive", values: []string{"No-Store"}, accept: true},
		{name: "with other directives", values: []string{"public, no-store, max-age=0"}, accept: true},
		{name: "second header", values: []string{"public", "NO-STORE"}, accept: true},
		{name: "quoted argument with comma", values: []string{`foo="a,b", no-store`}, accept: true},
		{name: "prefix in directive name", values: []string{"x-no-store"}, accept: false},
		{name: "suffix in directive name", values: []string{"no-store-foo"}, accept: false},
		{name: "with an argument", values: []string{"no-store=1"}, accept: false},
		{name: "inside a quoted argument", values: []string{`foo="no-store"`}, accept: false},
		{name: "inside a quoted comma argument", values: []string{`foo="a, no-store"`}, accept: false},
		{name: "unrelated directive", values: []string{"no-cache"}, accept: false},
		{name: "missing", values: nil, accept: false},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client := scriptedCredentialClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				resp := credentialResponse(t, request, "token-1")
				delete(resp.Header, "Cache-Control")
				for _, value := range test.values {
					resp.Header.Add("Cache-Control", value)
				}
				return resp, nil
			}))
			result, err := client.Use(context.Background(), request)
			if test.accept {
				if err != nil {
					t.Fatalf("Cache-Control %v was refused: %v", test.values, err)
				}
				if result.Destination != request.Destination {
					t.Fatalf("the accepted answer reads %+v", result)
				}
				return
			}
			if code := credentialCode(t, err); code != CodeCredentialUseUnavailable {
				t.Fatalf("Cache-Control %v reads %q, want %q", test.values, code, CodeCredentialUseUnavailable)
			}
		})
	}
}

// TestCredentialUse__refuses_an_answer_without_its_contract_fields verifies a
// 200 answer without the no-store header, a UTC expiry, or an object credential
// is refused (KOSD-C-114).
func TestCredentialUse__refuses_an_answer_without_its_contract_fields(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	}
	cases := []struct {
		name   string
		write  func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest)
		reason string
	}{
		{
			name: "expiry not UTC",
			write: func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest) {
				answer := credentialAnswer(request, "token-1")
				answer["expiresAt"] = "2026-12-07T10:00:00+08:00"
				writeCredentialHeaders(w)
				writeAnswerBody(t, w, answer)
			},
			reason: CodeCredentialRequestInvalid,
		},
		{
			name: "credential not an object",
			write: func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest) {
				answer := credentialAnswer(request, "token-1")
				answer["credential"] = "token-1"
				writeCredentialHeaders(w)
				writeAnswerBody(t, w, answer)
			},
			reason: CodeCredentialRequestInvalid,
		},
		{
			name: "no-store missing",
			write: func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest) {
				writeAnswerBody(t, w, credentialAnswer(request, "token-1"))
			},
			reason: CodeCredentialUseUnavailable,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client := scriptedCredentialClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				recorder := httptest.NewRecorder()
				test.write(t, recorder, request)
				return recorder.Result(), nil
			}))
			_, err := client.Use(context.Background(), request)
			if code := credentialCode(t, err); code != test.reason {
				t.Fatalf("the malformed answer reads %q, want %q", code, test.reason)
			}
		})
	}
}

// TestCredentialUse__refuses_an_incomplete_attempt_before_the_request verifies
// a request field is never sent empty (KOSD-C-112).
func TestCredentialUse__refuses_an_incomplete_attempt_before_the_request(t *testing.T) {
	called := false
	client := scriptedCredentialClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		called = true
		return httpResponse(http.StatusNoContent, ""), nil
	}))
	for _, request := range []CredentialUseRequest{
		{ChannelUID: "channel-uid", ConfigVersion: "42.0", Destination: "https://hooks.example.test"},
		{AttemptID: "attempt-1", ConfigVersion: "42.0", Destination: "https://hooks.example.test"},
		{AttemptID: "attempt-1", ChannelUID: "channel-uid", Destination: "https://hooks.example.test"},
		{AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0"},
		{AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42", Destination: "https://hooks.example.test"},
	} {
		_, err := client.Use(context.Background(), request)
		if code := credentialCode(t, err); code != CodeCredentialRequestInvalid {
			t.Errorf("an incomplete request reads %q, want %q", code, CodeCredentialRequestInvalid)
		}
	}
	if called {
		t.Fatalf("an incomplete request reached the control plane")
	}
}

// TestCredentialUse__maps_a_transport_failure verifies no answer reads as a
// transport failure, not as the control plane's retryable unavailable answer
// (NOTIFY-C-12, KOSD-C-114).
func TestCredentialUse__maps_a_transport_failure(t *testing.T) {
	client := scriptedCredentialClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial tcp: connection refused")
	}))
	_, err := client.Use(context.Background(), CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	})
	if code := credentialCode(t, err); code != CodeCredentialTransportFailed {
		t.Fatalf("a transport failure reads %q, want %q", code, CodeCredentialTransportFailed)
	}
}

// TestCredentialUse__surfaces_no_credential_in_a_failure verifies a failure body
// containing the credential does not echo it (NOTIFY-C-5).
func TestCredentialUse__surfaces_no_credential_in_a_failure(t *testing.T) {
	const secret = "never-log-this-credential"
	client := scriptedCredentialClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		resp := httpResponse(http.StatusForbidden,
			`{"code":"credential_use_forbidden","credential":{"token":"`+secret+`"}}`)
		resp.Header.Set("Content-Type", "application/json")
		return resp, nil
	}))
	_, err := client.Use(context.Background(), CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	})
	if err == nil {
		t.Fatalf("the forbidden request succeeded")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("the credential failure renders the credential: %v", err)
	}
}

// credentialCode reads the stable code one credential failure carries.
func credentialCode(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatalf("the credential request succeeded unexpectedly")
	}
	var coded *CredentialError
	if !errors.As(err, &coded) {
		t.Fatalf("the credential failure is %T, want *CredentialError: %v", err, err)
	}
	return coded.Code
}

// credentialAnswer builds one valid echo.
func credentialAnswer(request CredentialUseRequest, secret string) map[string]any {
	return map[string]any{
		"attemptID":     request.AttemptID,
		"channelUID":    request.ChannelUID,
		"configVersion": request.ConfigVersion,
		"destination":   request.Destination,
		"expiresAt":     time.Now().Add(30 * time.Second).UTC().Format(time.RFC3339),
		"credential":    map[string]any{"bearerToken": secret},
	}
}

// writeCredentialHeaders writes the cache directive the contract fixes.
func writeCredentialHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
}

// writeAnswerBody encodes one answer.
func writeAnswerBody(t *testing.T, w http.ResponseWriter, answer map[string]any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(answer); err != nil {
		t.Errorf("encode the answer: %v", err)
	}
}
