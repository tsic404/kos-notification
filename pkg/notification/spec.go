package notification

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"
)

// Rejection is a product refusal a caller can act on: a stable code, the field
// the caller has to correct when the refusal names one, and the reason the
// user reads (KOSD-C-12).
type Rejection struct {
	Code   string `json:"code"`
	Field  string `json:"field,omitempty"`
	Reason string `json:"reason"`
}

// Error returns the user-facing reason.
func (r *Rejection) Error() string { return r.Reason }

// Stable rejection codes (KOSD-C-12, NOTIFY-C-1).
const (
	CodeForbidden           = "Forbidden"
	CodeUndeclaredClass     = "UndeclaredClass"
	CodeInvalidChannel      = "InvalidChannel"
	CodeInvalidSubscription = "InvalidSubscription"
	CodeRecordNotVisible    = "RecordNotVisible"

	CodeChannelTypeUnsupported = "channel_type_unsupported"
	CodeChannelFieldRequired   = "channel_field_required"
	CodeChannelFieldInvalid    = "channel_field_invalid"
	CodeChannelFieldUnknown    = "channel_field_unknown"
)

// ChannelTypeWebhook is the one channel type the product supports
// (NOTIFY-C-1, NOTIFY-ADR-001).
const ChannelTypeWebhook = "webhook"

// SupportedChannelTypes is the type list the create entry shows and the write
// accepts; one list feeds both (NOTIFY-C-1).
func SupportedChannelTypes() []string { return []string{ChannelTypeWebhook} }

// TokenState is the three-way state a submitted bearerToken carries: omitted,
// explicit null, or a new value (NOTIFY-C-1).
type TokenState uint8

const (
	// TokenOmitted leaves the field out of the submission.
	TokenOmitted TokenState = iota
	// TokenNull submits an explicit null, which clears the credential.
	TokenNull
	// TokenValue submits a new credential value.
	TokenValue
)

// BearerToken is the write-only bearerToken field of a channel configuration
// (NOTIFY-C-1). The zero value omits the field; it never carries a value into
// a stored object or a read projection (NOTIFY-C-5).
type BearerToken struct {
	state TokenState
	value string
}

// SetBearerToken submits a new credential value.
func SetBearerToken(value string) BearerToken {
	return BearerToken{state: TokenValue, value: value}
}

// ClearBearerToken submits an explicit null, which clears the credential.
func ClearBearerToken() BearerToken { return BearerToken{state: TokenNull} }

// State returns whether the field was omitted, null, or carried a value.
func (t BearerToken) State() TokenState { return t.state }

// Value returns the submitted value and whether one was submitted.
func (t BearerToken) Value() (string, bool) { return t.value, t.state == TokenValue }

// IsZero reports whether the field was omitted, so JSON omits it.
func (t BearerToken) IsZero() bool { return t.state == TokenOmitted }

// UnmarshalJSON reads null or a string; any other shape is an error the write
// path maps onto channel_field_invalid.
func (t *BearerToken) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "null" {
		t.state, t.value = TokenNull, ""
		return nil
	}
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return fmt.Errorf("bearerToken is not a string or null")
	}
	t.state, t.value = TokenValue, value
	return nil
}

// MarshalJSON renders the submitted state; an omitted field never reaches
// JSON because IsZero keeps it out.
func (t BearerToken) MarshalJSON() ([]byte, error) {
	if t.state == TokenValue {
		return json.Marshal(t.value)
	}
	return []byte("null"), nil
}

// ChannelConfiguration is the closed configuration object of a channel
// (NOTIFY-C-1).
type ChannelConfiguration struct {
	// Endpoint is the absolute https:// destination (1-2048 ASCII bytes).
	Endpoint string `json:"endpoint"`
	// BearerToken is write-only and sensitive; submitted values never enter the
	// stored channel object (NOTIFY-C-5).
	BearerToken BearerToken `json:"bearerToken,omitzero"`
}

// ChannelSpec is the closed channel configuration schema (NOTIFY-C-1): only
// type and configuration are accepted.
type ChannelSpec struct {
	Type          string               `json:"type"`
	Configuration ChannelConfiguration `json:"configuration"`
}

// Stored returns the object-stored spec: the write-only bearerToken never
// belongs in a channel object (NOTIFY-C-5).
func (s ChannelSpec) Stored() ChannelSpec {
	s.Configuration.BearerToken = BearerToken{}
	return s
}

// Validate rejects a channel configuration the product does not accept, with
// the contract's stable code and the field the caller has to correct
// (NOTIFY-C-1).
func (s ChannelSpec) Validate() error {
	if !slices.Contains(SupportedChannelTypes(), s.Type) {
		return &Rejection{
			Code:   CodeChannelTypeUnsupported,
			Field:  "spec.type",
			Reason: fmt.Sprintf("不支持的渠道类型 %q；可用类型：%s", s.Type, strings.Join(SupportedChannelTypes(), ", ")),
		}
	}
	if err := validateChannelEndpoint(s.Configuration.Endpoint); err != nil {
		return err
	}
	if value, ok := s.Configuration.BearerToken.Value(); ok {
		if err := validateBearerToken(value); err != nil {
			return err
		}
		if err := validateTokenInEndpoint(s.Configuration.Endpoint, value); err != nil {
			return err
		}
	}
	return nil
}

// DecodeChannelSpec decodes one submitted channel spec against the closed
// schema (NOTIFY-C-1). An unsupported type is refused before the configuration
// fields are validated.
func DecodeChannelSpec(data []byte) (ChannelSpec, error) {
	var record map[string]json.RawMessage
	if err := json.Unmarshal(data, &record); err != nil || record == nil {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldInvalid, Field: "spec", Reason: "渠道配置必须是 JSON 对象",
		}
	}
	rawType, ok := record["type"]
	if !ok {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldRequired, Field: "spec.type", Reason: "渠道缺少必填字段 spec.type",
		}
	}
	spec := ChannelSpec{}
	if trimmed := strings.TrimSpace(string(rawType)); !strings.HasPrefix(trimmed, `"`) {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldInvalid, Field: "spec.type", Reason: "spec.type 必须是字符串",
		}
	}
	if err := json.Unmarshal(rawType, &spec.Type); err != nil {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldInvalid, Field: "spec.type", Reason: "spec.type 必须是字符串",
		}
	}
	if !slices.Contains(SupportedChannelTypes(), spec.Type) {
		return ChannelSpec{}, &Rejection{
			Code:   CodeChannelTypeUnsupported,
			Field:  "spec.type",
			Reason: fmt.Sprintf("不支持的渠道类型 %q；可用类型：%s", spec.Type, strings.Join(SupportedChannelTypes(), ", ")),
		}
	}
	for _, key := range sortedRecordKeys(record) {
		if key != "type" && key != "configuration" {
			return ChannelSpec{}, &Rejection{
				Code: CodeChannelFieldUnknown, Field: "spec." + key, Reason: fmt.Sprintf("渠道配置不接受未知字段 %q", key),
			}
		}
	}
	rawConfiguration, ok := record["configuration"]
	if !ok {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldRequired, Field: "spec.configuration", Reason: "渠道缺少必填字段 spec.configuration",
		}
	}
	var configuration map[string]json.RawMessage
	if err := json.Unmarshal(rawConfiguration, &configuration); err != nil || configuration == nil {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldInvalid, Field: "spec.configuration", Reason: "spec.configuration 必须是对象",
		}
	}
	for _, key := range sortedRecordKeys(configuration) {
		if key != "endpoint" && key != "bearerToken" {
			return ChannelSpec{}, &Rejection{
				Code:   CodeChannelFieldUnknown,
				Field:  "spec.configuration." + key,
				Reason: fmt.Sprintf("渠道配置不接受未知字段 %q", key),
			}
		}
	}
	rawEndpoint, ok := configuration["endpoint"]
	if !ok {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldRequired, Field: "spec.configuration.endpoint",
			Reason: "渠道缺少必填字段 spec.configuration.endpoint",
		}
	}
	if err := json.Unmarshal(rawEndpoint, &spec.Configuration.Endpoint); err != nil {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldInvalid, Field: "spec.configuration.endpoint",
			Reason: "spec.configuration.endpoint 必须是字符串",
		}
	}
	if spec.Configuration.Endpoint == "" {
		return ChannelSpec{}, &Rejection{
			Code: CodeChannelFieldInvalid, Field: "spec.configuration.endpoint",
			Reason: "spec.configuration.endpoint 不能为空",
		}
	}
	if rawToken, ok := configuration["bearerToken"]; ok {
		if err := json.Unmarshal(rawToken, &spec.Configuration.BearerToken); err != nil {
			return ChannelSpec{}, &Rejection{
				Code: CodeChannelFieldInvalid, Field: "spec.configuration.bearerToken",
				Reason: "spec.configuration.bearerToken 必须是字符串或 null",
			}
		}
	}
	if err := spec.Validate(); err != nil {
		return ChannelSpec{}, err
	}
	return spec, nil
}

// sortedRecordKeys returns the keys of a JSON object in lexical order so the
// refusal for an invalid submission is deterministic.
func sortedRecordKeys(record map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(record))
	for key := range record {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// validateChannelEndpoint enforces the endpoint rules of NOTIFY-C-1: an
// absolute https:// URI with a multi-label DNS name, no user info, query,
// fragment, whitespace or malformed escape, and only the default port.
func validateChannelEndpoint(endpoint string) error {
	invalid := func(reason string) error {
		return &Rejection{Code: CodeChannelFieldInvalid, Field: "spec.configuration.endpoint", Reason: reason}
	}
	if endpoint == "" {
		return &Rejection{
			Code: CodeChannelFieldRequired, Field: "spec.configuration.endpoint",
			Reason: "渠道缺少必填字段 spec.configuration.endpoint",
		}
	}
	if len(endpoint) > 2048 {
		return invalid("endpoint 超过 2048 字节")
	}
	for index := 0; index < len(endpoint); index++ {
		if endpoint[index] < 0x21 || endpoint[index] > 0x7e {
			return invalid("endpoint 只能是可打印 ASCII 且不能含空白或控制字符")
		}
	}
	if !strings.HasPrefix(endpoint, "https://") {
		return invalid("endpoint 必须是绝对 https:// URI")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Opaque != "" {
		return invalid("endpoint 不是合法的 https URI")
	}
	if parsed.User != nil {
		return invalid("endpoint 不允许用户信息")
	}
	if parsed.Host == "" {
		return invalid("endpoint 缺少主机名")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawFragment != "" {
		return invalid("endpoint 不允许查询或片段")
	}
	host := parsed.Host
	if strings.ContainsAny(host, "[]") {
		return invalid("endpoint 不接受 IP 字面量")
	}
	hostname := parsed.Hostname()
	if parsed.Port() != "" && parsed.Port() != "443" {
		return invalid("endpoint 端口只能省略或为 443")
	}
	if host != hostname && host != hostname+":443" {
		return invalid("endpoint 主机或端口不合法")
	}
	if ip, err := netip.ParseAddr(hostname); err == nil && ip.IsValid() {
		return invalid("endpoint 不接受 IP 字面量")
	}
	if len(hostname) == 0 || len(hostname) > 253 {
		return invalid("endpoint 主机名长度必须在 1 到 253 字节之间")
	}
	labels := strings.Split(hostname, ".")
	if len(labels) < 2 {
		return invalid("endpoint 主机名至少需要两段 DNS 标签")
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 {
			return invalid("endpoint 主机名标签长度必须在 1 到 63 字节之间")
		}
		for index := 0; index < len(label); index++ {
			char := label[index]
			alnum := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9'
			if !alnum && char != '-' {
				return invalid("endpoint 主机名只能包含 ASCII 字母、数字和连字符")
			}
			if char == '-' && (index == 0 || index == len(label)-1) {
				return invalid("endpoint 主机名标签不能以连字符开头或结尾")
			}
		}
	}
	if _, err := channelPathSegments(endpoint); err != nil {
		return invalid(err.Error())
	}
	return nil
}

// validateBearerToken enforces RFC 6750's b64token character set and the
// 1-2048 byte bound of NOTIFY-C-1.
func validateBearerToken(token string) error {
	invalid := func(reason string) error {
		return &Rejection{Code: CodeChannelFieldInvalid, Field: "spec.configuration.bearerToken", Reason: reason}
	}
	if len(token) == 0 || len(token) > 2048 {
		return invalid("bearerToken 长度必须在 1 到 2048 字节之间")
	}
	index := 0
	for index < len(token) && token[index] != '=' {
		if !isBearerTokenChar(token[index]) {
			return invalid("bearerToken 只能包含 RFC 6750 token 字符和末尾填充")
		}
		index++
	}
	if index == 0 {
		return invalid("bearerToken 不能以填充字符开头")
	}
	for ; index < len(token); index++ {
		if token[index] != '=' {
			return invalid("bearerToken 的填充字符只能位于末尾")
		}
	}
	return nil
}

// isBearerTokenChar reports whether one byte is an RFC 6750 b64token character.
func isBearerTokenChar(char byte) bool {
	return char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' ||
		char >= '0' && char <= '9' || strings.IndexByte("-._~+/", char) >= 0
}

// validateTokenInEndpoint rejects an endpoint whose decoded path segment
// equals the credential value (NOTIFY-C-1).
func validateTokenInEndpoint(endpoint, token string) error {
	if token == "" {
		return nil
	}
	segments, err := channelPathSegments(endpoint)
	if err != nil {
		return &Rejection{
			Code: CodeChannelFieldInvalid, Field: "spec.configuration.endpoint", Reason: err.Error(),
		}
	}
	for _, segment := range segments {
		if segment == token {
			return &Rejection{
				Code:   CodeChannelFieldInvalid,
				Field:  "spec.configuration.endpoint",
				Reason: "endpoint 的路径段不能包含凭据值",
			}
		}
	}
	return nil
}

// channelPathSegments splits the endpoint's literal path on '/', checks every
// percent escape, and decodes each segment exactly once (NOTIFY-C-1).
func channelPathSegments(endpoint string) ([]string, error) {
	rest := strings.TrimPrefix(endpoint, "https://")
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		return nil, nil
	}
	path := rest[slash+1:]
	raw := strings.Split(path, "/")
	segments := make([]string, 0, len(raw))
	for _, segment := range raw {
		if err := validatePercentEscapes(segment); err != nil {
			return nil, fmt.Errorf("endpoint 含无效的百分号转义")
		}
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			return nil, fmt.Errorf("endpoint 含无效的百分号转义")
		}
		segments = append(segments, decoded)
	}
	return segments, nil
}

// validatePercentEscapes requires every '%' to introduce two hex digits.
func validatePercentEscapes(segment string) error {
	for index := 0; index < len(segment); index++ {
		if segment[index] != '%' {
			continue
		}
		if index+2 >= len(segment) || !isHex(segment[index+1]) || !isHex(segment[index+2]) {
			return fmt.Errorf("malformed percent escape")
		}
		index += 2
	}
	return nil
}

// isHex reports whether one byte is an ASCII hex digit.
func isHex(char byte) bool {
	return char >= '0' && char <= '9' || char >= 'a' && char <= 'f' || char >= 'A' && char <= 'F'
}

// Channel is a channel configuration as a read returns it: the non-sensitive
// items and whether a credential is set, never its value (NOTIFY-C-5).
//
// UID and ConfigVersion are the native identity of a channel the delivery
// backend reads itself. They are not part of the declared projection: a
// credential request names them so the control plane can match the approved
// configuration (NOTIFY-C-10).
type Channel struct {
	Name          string `json:"name"`
	Type          string `json:"type"`
	Endpoint      string `json:"endpoint"`
	CredentialSet bool   `json:"credentialSet"`
	// Legacy marks a channel stored in the retained spec.kind/spec.endpoint
	// shape. It is readable but never delivered (NOTIFY-C-1, ADR-001).
	Legacy        bool   `json:"legacy,omitempty"`
	UID           string `json:"-"`
	ConfigVersion string `json:"-"`
}

// ValidConfigVersion reports whether value has NOTIFY-C-10's
// <generation>.<credentialRevision> form: two non-negative decimal integers
// without leading zeros except "0".
func ValidConfigVersion(value string) bool {
	parts := strings.Split(value, ".")
	if len(parts) != 2 {
		return false
	}
	for _, part := range parts {
		if part == "" || (len(part) > 1 && part[0] == '0') {
			return false
		}
		for index := 0; index < len(part); index++ {
			if part[index] < '0' || part[index] > '9' {
				return false
			}
		}
	}
	return true
}

// Deliverable reports whether the channel carries a current webhook
// configuration the controller may send to (NOTIFY-C-1).
func (c Channel) Deliverable() bool {
	if c.Legacy || c.Type != ChannelTypeWebhook || c.UID == "" {
		return false
	}
	spec := ChannelSpec{
		Type:          c.Type,
		Configuration: ChannelConfiguration{Endpoint: c.Endpoint},
	}
	return spec.Validate() == nil
}

// ProjectChannel reads a channel configuration (NOTIFY-C-5).
func ProjectChannel(name string, spec ChannelSpec, credentialSet bool) Channel {
	return Channel{
		Name:          name,
		Type:          spec.Type,
		Endpoint:      spec.Configuration.Endpoint,
		CredentialSet: credentialSet,
	}
}

// ProjectLegacyChannel reads a retained spec.kind/spec.endpoint channel. The
// channel stays readable and is never delivered (NOTIFY-C-1, ADR-001).
func ProjectLegacyChannel(name, kind, endpoint string, credentialSet bool) Channel {
	return Channel{
		Name:          name,
		Type:          kind,
		Endpoint:      endpoint,
		CredentialSet: credentialSet,
		Legacy:        true,
	}
}

// SourceGroup is the API group the kernel serves its own object classes in.
const SourceGroup = "kos.tsic.top"

// normalSource returns the canonical form of an object reference: its API group
// reads as a group even when a writer stored an apiVersion, and an Application
// is addressed by the core group the product uses, whichever spelling the
// reference carried. Matching and state reads compare this form, so a
// subscription and an event or record that name the same object are equal
// regardless of how the writer spelled the group (NOTIFY-C-1, NOTIFY-C-2).
func normalSource(ref ObjectRef) ObjectRef {
	if slash := strings.Index(ref.APIGroup, "/"); slash >= 0 {
		ref.APIGroup = ref.APIGroup[:slash]
	}
	if ref.Kind == KindApplication && ref.APIGroup == SourceGroup {
		ref.APIGroup = ""
	}
	return ref
}

// ObjectRef names one source object (NOTIFY-C-2).
type ObjectRef struct {
	APIGroup  string `json:"apiGroup,omitempty"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
}

// SubscriptionSpec is a subscription object's spec (NOTIFY-C-1): the match
// conditions and the target channel set. The target set may be empty.
type SubscriptionSpec struct {
	// Source selects the object whose events match.
	Source ObjectRef `json:"source"`
	// Reasons selects event reasons; an empty list admits every reason.
	Reasons []string `json:"reasons,omitempty"`
	// Channels lists the channel names one match is delivered to; an empty set
	// produces no delivery attempt or record.
	Channels []string `json:"channels"`
}

// Validate rejects a subscription the product does not accept, with the reason
// the user reads (NOTIFY-C-1).
func (s SubscriptionSpec) Validate() error {
	if strings.TrimSpace(s.Source.Kind) == "" {
		return &Rejection{Code: CodeInvalidSubscription, Reason: "订阅没有指定来源对象的类型"}
	}
	if strings.TrimSpace(s.Source.Name) == "" {
		return &Rejection{Code: CodeInvalidSubscription, Reason: "订阅没有指定来源对象的名称"}
	}
	seen := make(map[string]bool, len(s.Channels))
	for _, channel := range s.Channels {
		if strings.TrimSpace(channel) == "" {
			return &Rejection{Code: CodeInvalidSubscription, Reason: "订阅的渠道集合里有空名称"}
		}
		if seen[channel] {
			return &Rejection{Code: CodeInvalidSubscription,
				Reason: fmt.Sprintf("订阅的渠道 %q 声明了两次", channel)}
		}
		seen[channel] = true
	}
	return nil
}

// Targets returns the target channel set of one subscription (NOTIFY-C-1).
func (s SubscriptionSpec) Targets() []string {
	targets := make([]string, 0, len(s.Channels))
	return append(targets, s.Channels...)
}

// Subscription is a subscription as a read returns it.
type Subscription struct {
	Name     string    `json:"name"`
	Source   ObjectRef `json:"source"`
	Reasons  []string  `json:"reasons,omitempty"`
	Channels []string  `json:"channels"`
}

// ProjectSubscription reads a subscription (NOTIFY-C-1).
func ProjectSubscription(name string, spec SubscriptionSpec) Subscription {
	return Subscription{
		Name:     name,
		Source:   spec.Source,
		Reasons:  append([]string(nil), spec.Reasons...),
		Channels: spec.Targets(),
	}
}

// Delivery results of one attempt (NOTIFY-C-3).
const (
	ResultDelivered = "Delivered"
	ResultFailed    = "Failed"
	// ResultPending is the durable first record of an attempt persisted before
	// the send; the controller completes it with Delivered or Failed.
	ResultPending = "Pending"
)

// Controller-internal record annotations. They live on metadata.annotations,
// never in the user-readable spec: one states the frozen target set of a state
// trigger (Event triggers keep it in spec.triggerChannelUIDs), and the other
// distinguishes a prepared record that was never sent from one whose send may
// have started (NOTIFY-C-2, NOTIFY-C-3).
const (
	RecordTargetChannelUIDsAnnotation = "kosd.tsic.top/delivery-target-channel-uids"
	RecordAttemptPhaseAnnotation      = "kosd.tsic.top/delivery-attempt-phase"
	RecordPhasePrepared               = "prepared"
	RecordPhaseStarted                = "started"
)

// RecordSpec is the declared face of a delivery record (NOTIFY-C-3): the
// trigger, the source, subscription and channel identities, the attempt and
// its result. Instances are written by the delivery controller; no user write
// exists.
type RecordSpec struct {
	// TriggerUID is the stable identity of one accepted trigger: for an event
	// it is the SHA-256 of the length-prefixed sourceEventUID and
	// subscriptionUID; a state transition derives it from the transition.
	TriggerUID string `json:"triggerUID"`
	// SourceEventUID is the run-kernel event UID; present only on Event
	// triggers.
	SourceEventUID string `json:"sourceEventUID,omitempty"`
	// TriggerChannelUIDs is the frozen target channel UID snapshot of an Event
	// trigger, sorted and deduplicated; present only on Event triggers.
	TriggerChannelUIDs []string `json:"triggerChannelUIDs,omitempty"`
	// Channel is the target channel name.
	Channel string `json:"channel"`
	// ChannelUID is the target channel's immutable UID.
	ChannelUID string `json:"channelUID"`
	// Subscription is the rule that matched.
	Subscription string `json:"subscription"`
	// SubscriptionUID is the matching subscription's immutable UID.
	SubscriptionUID string `json:"subscriptionUID"`
	// Source is the object the event was about. It is kept as a value, so the
	// record neither blocks the source's deletion nor disappears with it
	// (NOTIFY-C-6).
	Source ObjectRef `json:"source"`
	// SourceUID is the source object's immutable UID.
	SourceUID string `json:"sourceUID"`
	// AttemptUID identifies this attempt; a retry gets a fresh one.
	AttemptUID string `json:"attemptUID"`
	// Attempt is the attempt number, starting at one.
	Attempt int `json:"attempt"`
	// At is the moment the trigger happened.
	At time.Time `json:"at"`
	// Result is Delivered, Failed or Pending.
	Result string `json:"result"`
	// Reason explains a failed attempt.
	Reason string `json:"reason,omitempty"`
}

// Record is one delivery record as a read returns it.
type Record struct {
	Name string     `json:"name"`
	Spec RecordSpec `json:"spec"`
	// ResourceVersion is the native object version a conditional update must
	// submit. It is controller-internal and never part of the user projection.
	ResourceVersion string `json:"-"`
	// Annotations are the controller-internal metadata persisted on the stored
	// object. They are omitted from the user projection.
	Annotations map[string]string `json:"-"`
}
