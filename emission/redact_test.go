package emission_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/emet-labs/sentinel-probe-go/emission"
	"github.com/emet-labs/sentinel-probe-go/otlp"
)

func TestOptionsAndProbeTracerPrintNoBearerToken(t *testing.T) {
	const token = "sentinel-leak-canary-717"
	forms := []string{
		token,
		base64.StdEncoding.EncodeToString([]byte("Bearer " + token)),
		hex.EncodeToString([]byte(token)),
		hex.EncodeToString([]byte("Bearer " + token)),
	}
	options := emission.Options{
		TracerName:   "probe.test",
		Endpoint:     "http://127.0.0.1:1",
		SourceHandle: "sagashop-order",
		BearerToken:  token,
		Async:        emission.AsyncOptions{Synchronous: true},
	}
	tracer := emission.NewProbeTracer(options)
	values := map[string]any{
		"Options":        options,
		"&Options":       &options,
		"nested Options": struct{ Inner emission.Options }{options},
		"ProbeTracer":    *tracer,
		"&ProbeTracer":   tracer,
		"AsyncProcessor": tracer.Exporter,
	}
	for name, value := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
			out := fmt.Sprintf(verb, value)
			for _, form := range forms {
				if strings.Contains(out, form) {
					t.Fatalf("%s %s leaks %q in %q", name, verb, form, out)
				}
			}
		}
	}
	var text, structured bytes.Buffer
	slog.New(slog.NewTextHandler(&text, nil)).Info("probe", "options", options)
	slog.New(slog.NewJSONHandler(&structured, nil)).Info("probe", "options", options)
	for _, out := range []string{text.String(), structured.String()} {
		if strings.Contains(out, token) || !strings.Contains(out, otlp.Redacted) {
			t.Fatalf("slog prints %q", out)
		}
	}
}
