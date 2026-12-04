package emission

import (
	"fmt"
	"log/slog"

	"github.com/emet-labs/sentinel-probe-go/otlp"
)

// redactedOptions is Options without methods, so Format can re-print it
// without recursion. %#v therefore names emission.redactedOptions.
type redactedOptions Options

// Format prints Options, or a pointer to it, with every verb and flag, with a
// non-empty BearerToken replaced by otlp.Redacted (#717). A pointer prints
// without its leading &. The string the caller passed in is the caller's own
// copy, and an Options held in an unexported field of the caller's struct is
// printed by fmt without calling Format. A struct that embeds Options prints
// and logs as Options alone, since Format and LogValue are promoted; see the
// otlp config structs.
func (o Options) Format(state fmt.State, verb rune) {
	o.BearerToken = otlp.RedactBearerToken(o.BearerToken)
	_, _ = fmt.Fprintf(state, fmt.FormatString(state, verb), redactedOptions(o))
}

// LogValue logs Options with BearerToken redacted (#717).
func (o Options) LogValue() slog.Value { return slog.StringValue(fmt.Sprintf("%+v", o)) }
