package otlp

import (
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strings"
)

// b64token is RFC 6750's credential grammar, 1*( ALPHA / DIGIT / "-" / "." /
// "_" / "~" / "+" / "/" ) *"=", the same check Sentinel applies.
var b64token = regexp.MustCompile(`^[A-Za-z0-9\-._~+/]+=*$`)

// Redacted is what every SDK-owned value holding a bearer token prints in
// its place (#717).
const Redacted = "[REDACTED]"

// secret holds an Authorization value so that printing, marshalling or
// logging an exporter never shows it (#717). The value sits behind a
// pointer: fmt does not call methods on unexported struct fields, and a
// pointer there prints as an address, not the string. String, GoString and
// Format cover every fmt verb and flag (%x and %q would otherwise bypass
// String); MarshalJSON, MarshalText and LogValue cover encoding/json and
// log/slog. Only reveal reads it, where the header is set.
type secret struct{ value *string }

func newSecret(value string) secret {
	if value == "" {
		return secret{}
	}
	return secret{value: &value}
}

// reveal returns the Authorization value, or "" when none is configured.
func (s secret) reveal() string {
	if s.value == nil {
		return ""
	}
	return *s.value
}

func (secret) String() string                 { return Redacted }
func (secret) GoString() string               { return Redacted }
func (secret) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, Redacted) }
func (secret) MarshalJSON() ([]byte, error)   { return []byte(`"` + Redacted + `"`), nil }
func (secret) MarshalText() ([]byte, error)   { return []byte(Redacted), nil }
func (secret) LogValue() slog.Value           { return slog.StringValue(Redacted) }

// bearerHeader returns the Authorization value for a Probe's client
// credential (#457, #705). An empty token means none is configured and
// returns an empty secret. A token that trims to empty or is not an RFC 6750
// b64token is refused; the refusal never carries the token.
func bearerHeader(token string) (secret, error) {
	if token == "" {
		return secret{}, nil
	}
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return secret{}, refuse("invalid-bearer-token", "bearer token must not be blank")
	}
	if !b64token.MatchString(trimmed) {
		return secret{}, refuse("invalid-bearer-token", "bearer token must be an RFC 6750 b64token")
	}
	return newSecret("Bearer " + trimmed), nil
}

// RedactBearerToken returns token unchanged when it is empty and Redacted
// otherwise. The config structs' Format methods use it; it is exported so the
// emission package's Options can do the same.
func RedactBearerToken(token string) string {
	if token == "" {
		return ""
	}
	return Redacted
}

// The config structs below keep BearerToken a plain string so a caller can
// still write BearerToken: os.Getenv(...). Each has a value-receiver Format
// that prints the struct, or a pointer to it, with every verb and flag, with
// a non-empty BearerToken replaced by Redacted, and a LogValue that does the
// same for log/slog. To avoid recursion each re-prints through a method-less
// copy, so %#v names that copy's type (for example otlp.redactedTraceConfig),
// and a pointer prints without its leading &. Format and LogValue are
// promoted through embedding: a host struct that embeds one of these configs
// prints and logs as that config alone, without the host's own fields; hold
// the config in a named field to print both.
//
// The honest limit: the string the caller passed in is the caller's own copy,
// and only these SDK-owned structs are guaranteed. A config held in an
// unexported field of the caller's own struct is printed by fmt without
// calling Format, and reflection (go-spew, encoding/json of the config) reads
// the field directly.

type (
	redactedTraceConfig        TraceConfig
	redactedHeartbeatConfig    HeartbeatConfig
	redactedCompletenessExport CompletenessExport
)

func reprint(state fmt.State, verb rune, view any) {
	_, _ = fmt.Fprintf(state, fmt.FormatString(state, verb), view)
}

// Format prints the config with BearerToken redacted (#717).
func (c TraceConfig) Format(state fmt.State, verb rune) {
	c.BearerToken = RedactBearerToken(c.BearerToken)
	reprint(state, verb, redactedTraceConfig(c))
}

// LogValue logs the config with BearerToken redacted (#717).
func (c TraceConfig) LogValue() slog.Value { return slog.StringValue(fmt.Sprintf("%+v", c)) }

// Format prints the config with BearerToken redacted (#717).
func (c HeartbeatConfig) Format(state fmt.State, verb rune) {
	c.BearerToken = RedactBearerToken(c.BearerToken)
	reprint(state, verb, redactedHeartbeatConfig(c))
}

// LogValue logs the config with BearerToken redacted (#717).
func (c HeartbeatConfig) LogValue() slog.Value { return slog.StringValue(fmt.Sprintf("%+v", c)) }

// Format prints the config with BearerToken redacted (#717).
func (c CompletenessExport) Format(state fmt.State, verb rune) {
	c.BearerToken = RedactBearerToken(c.BearerToken)
	reprint(state, verb, redactedCompletenessExport(c))
}

// LogValue logs the config with BearerToken redacted (#717).
func (c CompletenessExport) LogValue() slog.Value { return slog.StringValue(fmt.Sprintf("%+v", c)) }
