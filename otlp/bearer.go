package otlp

import (
	"regexp"
	"strings"
)

// b64token is RFC 6750's credential grammar, 1*( ALPHA / DIGIT / "-" / "." /
// "_" / "~" / "+" / "/" ) *"=", the same check Sentinel applies.
var b64token = regexp.MustCompile(`^[A-Za-z0-9\-._~+/]+=*$`)

// bearerHeader returns the Authorization value for a Probe's client
// credential (#457, #705). An empty token means none is configured and
// returns "". A token that trims to empty or is not an RFC 6750 b64token is
// refused; the refusal never carries the token.
func bearerHeader(token string) (string, error) {
	if token == "" {
		return "", nil
	}
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return "", refuse("invalid-bearer-token", "bearer token must not be blank")
	}
	if !b64token.MatchString(trimmed) {
		return "", refuse("invalid-bearer-token", "bearer token must be an RFC 6750 b64token")
	}
	return "Bearer " + trimmed, nil
}
