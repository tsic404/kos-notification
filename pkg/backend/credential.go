package backend

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// CredentialUsePath is the control plane's private credential-delivery entry
// (KOSD-C-112).
const CredentialUsePath = "/internal/v1/channel-credential-use"

// CredentialUseTimeout bounds one credential request. A control plane that does
// not answer leaves the attempt failed and retryable.
const CredentialUseTimeout = 10 * time.Second

// Stable credential failure codes (KOSD-C-114). They are also the record
// reasons a failed attempt writes (NOTIFY-C-12).
const (
	CodeCredentialUseForbidden          = "credential_use_forbidden"
	CodeCredentialRequestInvalid        = "credential_request_invalid"
	CodeCredentialAttemptClosed         = "credential_attempt_closed"
	CodeCredentialChannelNotDeliverable = "credential_channel_not_deliverable"
	CodeCredentialTargetMismatch        = "credential_target_mismatch"
	CodeChannelCredentialMissing        = "channel_credential_missing"
	CodeCredentialUseUnavailable        = "credential_use_unavailable"
	CodeCredentialTransportFailed       = "credential_transport_failed"
	CodeCredentialAttemptExpired        = "credential_attempt_expired"
)

// CredentialUseRequest is the only request body the credential entry accepts
// (KOSD-C-112). Every field is a non-empty string.
type CredentialUseRequest struct {
	AttemptID     string `json:"attemptID"`
	ChannelUID    string `json:"channelUID"`
	ConfigVersion string `json:"configVersion"`
	Destination   string `json:"destination"`
}

// CredentialUseResult is one accepted grant. Credential stays opaque: the
// channel type decides what its fields mean.
type CredentialUseResult struct {
	AttemptID     string
	ChannelUID    string
	ConfigVersion string
	Destination   string
	ExpiresAt     time.Time
	Credential    json.RawMessage
}

// CredentialError is one failed credential request. Reason is the stable code
// the record carries; Error never renders the credential or the response body.
type CredentialError struct {
	Code       string
	StatusCode int
	cause      error
}

// Error renders the stable code and, if one is known, the HTTP status.
func (e *CredentialError) Error() string {
	switch {
	case e.StatusCode != 0:
		return fmt.Sprintf("%s (HTTP %d)", e.Code, e.StatusCode)
	case e.cause != nil:
		return e.Code + ": " + e.cause.Error()
	default:
		return e.Code
	}
}

// Reason returns the stable code a delivery record carries (NOTIFY-C-12).
func (e *CredentialError) Reason() string { return e.Code }

// Unwrap exposes the transport failure without rendering it in Error.
func (e *CredentialError) Unwrap() error { return e.cause }

// CredentialUseClient requests one attempt's credential over mTLS. It keeps no
// credential after the call returns: the result is handed to the one send
// (NOTIFY-C-11).
type CredentialUseClient struct {
	baseURL string
	http    *http.Client
}

// NewCredentialUseClient builds the client for the control plane at baseURL.
// The TLS configuration must carry the approved client identity and the CA
// that signs the control plane's server certificate (KOSD-C-113).
func NewCredentialUseClient(baseURL string, tlsConfig *tls.Config) (*CredentialUseClient, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return nil, fmt.Errorf("notification backend: control plane URL %q must be an https URL", baseURL)
	}
	if tlsConfig == nil {
		return nil, fmt.Errorf("notification backend: the control plane client needs mTLS configuration")
	}
	config := tlsConfig.Clone()
	if config.MinVersion < tls.VersionTLS12 {
		config.MinVersion = tls.VersionTLS12
	}
	return &CredentialUseClient{
		baseURL: strings.TrimRight(parsed.String(), "/"),
		http: &http.Client{
			Timeout:   CredentialUseTimeout,
			Transport: &http.Transport{Proxy: nil, TLSClientConfig: config},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Use requests one attempt's credential and validates that the answer echoes
// the request before the caller can send anything (NOTIFY-C-11, KOSD-C-114).
func (c *CredentialUseClient) Use(ctx context.Context, request CredentialUseRequest) (CredentialUseResult, error) {
	if strings.TrimSpace(request.AttemptID) == "" || strings.TrimSpace(request.ChannelUID) == "" ||
		strings.TrimSpace(request.ConfigVersion) == "" || strings.TrimSpace(request.Destination) == "" ||
		!notification.ValidConfigVersion(request.ConfigVersion) {
		return CredentialUseResult{}, &CredentialError{Code: CodeCredentialRequestInvalid}
	}
	encoded, err := json.Marshal(request)
	if err != nil {
		return CredentialUseResult{}, &CredentialError{Code: CodeCredentialRequestInvalid, cause: err}
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+CredentialUsePath, bytes.NewReader(encoded))
	if err != nil {
		return CredentialUseResult{}, &CredentialError{Code: CodeCredentialRequestInvalid, cause: err}
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(httpRequest)
	if err != nil {
		// No HTTP answer is a transport failure (NOTIFY-C-12), distinct from a
		// control plane that answered 503 with credential_use_unavailable.
		return CredentialUseResult{}, &CredentialError{Code: CodeCredentialTransportFailed, cause: err}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return CredentialUseResult{}, &CredentialError{Code: CodeCredentialUseUnavailable, cause: err}
	}
	if response.StatusCode != http.StatusOK {
		return CredentialUseResult{}, credentialFailure(response.StatusCode, body)
	}
	if !hasNoStoreDirective(response.Header.Values("Cache-Control")) {
		return CredentialUseResult{}, &CredentialError{
			Code: CodeCredentialUseUnavailable, StatusCode: response.StatusCode,
			cause: fmt.Errorf("the credential answer is not marked no-store"),
		}
	}
	return decodeCredentialResult(request, body)
}

// hasNoStoreDirective reports whether a Cache-Control header carries the
// standalone no-store directive (case-insensitive), rather than merely a value
// or directive name that contains those bytes (KOSD-C-114).
func hasNoStoreDirective(values []string) bool {
	for _, value := range values {
		for _, directive := range splitCacheDirectives(value) {
			name, _, hasValue := strings.Cut(strings.TrimSpace(directive), "=")
			if !hasValue && strings.EqualFold(strings.TrimSpace(name), "no-store") {
				return true
			}
		}
	}
	return false
}

// splitCacheDirectives splits one Cache-Control value on commas that are not
// inside a quoted-string argument.
func splitCacheDirectives(value string) []string {
	parts := make([]string, 0, 2)
	start, quoted, escaped := 0, false, false
	for index := 0; index < len(value); index++ {
		switch {
		case escaped:
			escaped = false
		case quoted && value[index] == '\\':
			escaped = true
		case value[index] == '"':
			quoted = !quoted
		case value[index] == ',' && !quoted:
			parts = append(parts, value[start:index])
			start = index + 1
		}
	}
	return append(parts, value[start:])
}

// decodeCredentialResult validates the four echoed fields, the expiry, and the
// opaque credential object.
func decodeCredentialResult(request CredentialUseRequest, body []byte) (CredentialUseResult, error) {
	var answer struct {
		AttemptID     string          `json:"attemptID"`
		ChannelUID    string          `json:"channelUID"`
		ConfigVersion string          `json:"configVersion"`
		Destination   string          `json:"destination"`
		ExpiresAt     string          `json:"expiresAt"`
		Credential    json.RawMessage `json:"credential"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return CredentialUseResult{}, &CredentialError{Code: CodeCredentialUseUnavailable, cause: err}
	}
	if answer.AttemptID != request.AttemptID || answer.ChannelUID != request.ChannelUID ||
		answer.ConfigVersion != request.ConfigVersion || answer.Destination != request.Destination {
		return CredentialUseResult{}, &CredentialError{
			Code:  CodeCredentialRequestInvalid,
			cause: fmt.Errorf("the credential answer does not echo the request"),
		}
	}
	expiresAt, err := time.Parse(time.RFC3339, answer.ExpiresAt)
	_, offset := expiresAt.Zone()
	if err != nil || offset != 0 {
		return CredentialUseResult{}, &CredentialError{
			Code:  CodeCredentialRequestInvalid,
			cause: fmt.Errorf("the credential answer carries no RFC 3339 UTC expiry"),
		}
	}
	credential := bytes.TrimSpace(answer.Credential)
	if len(credential) == 0 || credential[0] != '{' || !json.Valid(credential) {
		return CredentialUseResult{}, &CredentialError{
			Code:  CodeCredentialRequestInvalid,
			cause: fmt.Errorf("the credential answer carries no JSON object"),
		}
	}
	return CredentialUseResult{
		AttemptID:     answer.AttemptID,
		ChannelUID:    answer.ChannelUID,
		ConfigVersion: answer.ConfigVersion,
		Destination:   answer.Destination,
		ExpiresAt:     expiresAt.UTC(),
		Credential:    answer.Credential,
	}, nil
}

// credentialFailure maps one non-200 answer onto the contract's code
// (KOSD-C-114).
func credentialFailure(status int, body []byte) error {
	sent := failureCode(body)
	code := CodeCredentialUseUnavailable
	switch status {
	case http.StatusForbidden:
		code = CodeCredentialUseForbidden
	case http.StatusBadRequest:
		code = CodeCredentialRequestInvalid
	case http.StatusUnprocessableEntity:
		if sent == CodeChannelCredentialMissing {
			code = CodeChannelCredentialMissing
		}
	case http.StatusServiceUnavailable:
		code = CodeCredentialUseUnavailable
	case http.StatusConflict:
		switch sent {
		case CodeCredentialAttemptClosed, CodeCredentialChannelNotDeliverable, CodeCredentialTargetMismatch:
			code = sent
		}
	}
	return &CredentialError{Code: code, StatusCode: status}
}

// failureCode reads the stable code from an error envelope. The control plane's
// public envelope nests it under "error"; KOSD-C-114 states the field itself.
func failureCode(body []byte) string {
	var envelope struct {
		Code  string `json:"code"`
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return ""
	}
	if envelope.Code != "" {
		return envelope.Code
	}
	return envelope.Error.Code
}
