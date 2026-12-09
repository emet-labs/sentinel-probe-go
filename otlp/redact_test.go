package otlp_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/emet-labs/sentinel-probe-go/otlp"
)

// leakToken is recognisable in any output that carries it (#717).
const leakToken = "sentinel-leak-canary-717"

// leakVerbs are the fmt verbs a host is likely to print a value with.
var leakVerbs = []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"}

// leakForms are the token and its Authorization header, raw, base64 and hex.
func leakForms() []string {
	header := "Bearer " + leakToken
	return []string{
		leakToken,
		base64.StdEncoding.EncodeToString([]byte(leakToken)),
		base64.StdEncoding.EncodeToString([]byte(header)),
		hex.EncodeToString([]byte(leakToken)),
		hex.EncodeToString([]byte(header)),
	}
}

// assertNoLeak fails when out carries the token in any form.
func assertNoLeak(t *testing.T, label, out string) {
	t.Helper()
	for _, form := range leakForms() {
		if strings.Contains(out, form) {
			t.Fatalf("%s leaks the bearer token (%q) in %q", label, form, out)
		}
	}
}

// assertPrintsRedacted prints value, a pointer to it, and both nested in an
// exported field, with every leak verb.
func assertPrintsRedacted[T any](t *testing.T, name string, value T) {
	t.Helper()
	nested := struct{ Inner T }{value}
	nestedPointer := struct{ Inner *T }{&value}
	for _, verb := range leakVerbs {
		assertNoLeak(t, name+" "+verb, fmt.Sprintf(verb, value))
		assertNoLeak(t, "&"+name+" "+verb, fmt.Sprintf(verb, &value))
		assertNoLeak(t, "nested "+name+" "+verb, fmt.Sprintf(verb, nested))
		assertNoLeak(t, "nested &"+name+" "+verb, fmt.Sprintf(verb, nestedPointer))
	}
}

// assertLogsRedacted logs value through slog's text and JSON handlers.
func assertLogsRedacted(t *testing.T, name string, value any) {
	t.Helper()
	var text, structured bytes.Buffer
	slog.New(slog.NewTextHandler(&text, nil)).Info("probe", "value", value)
	slog.New(slog.NewJSONHandler(&structured, nil)).Info("probe", "value", value)
	assertNoLeak(t, name+" slog text", text.String())
	assertNoLeak(t, name+" slog JSON", structured.String())
}

func TestConfigsPrintAndLogTheBearerTokenRedacted(t *testing.T) {
	trace := otlp.TraceConfig{Endpoint: "http://127.0.0.1:8080", SourceHandle: "sagashop-order", BearerToken: leakToken}
	heartbeat := otlp.HeartbeatConfig{Endpoint: "http://127.0.0.1:8080", SourceHandle: "sagashop-order", BearerToken: leakToken}
	completeness := otlp.CompletenessExport{Endpoint: "http://127.0.0.1:8080", SourceHandle: "sagashop-order", BearerToken: leakToken}
	assertPrintsRedacted(t, "TraceConfig", trace)
	assertPrintsRedacted(t, "HeartbeatConfig", heartbeat)
	assertPrintsRedacted(t, "CompletenessExport", completeness)
	assertLogsRedacted(t, "TraceConfig", trace)
	assertLogsRedacted(t, "HeartbeatConfig", heartbeat)
	assertLogsRedacted(t, "CompletenessExport", completeness)

	// Format re-prints everything else: the redaction is the only change.
	printed := fmt.Sprintf("%+v", trace)
	if !strings.Contains(printed, otlp.Redacted) || !strings.Contains(printed, "SourceHandle:sagashop-order") {
		t.Fatalf("TraceConfig prints %q", printed)
	}
	if empty := fmt.Sprintf("%+v", otlp.TraceConfig{}); strings.Contains(empty, otlp.Redacted) {
		t.Fatalf("an empty BearerToken prints %q, not empty", empty)
	}
}

func TestExportersPrintMarshalAndLogNoBearerToken(t *testing.T) {
	trace, err := otlp.NewTraceExporter(otlp.TraceConfig{Endpoint: "http://127.0.0.1:8080", SourceHandle: "sagashop-order", BearerToken: leakToken})
	if err != nil {
		t.Fatal(err)
	}
	completeness, err := otlp.NewCompletenessExporter(otlp.CompletenessExport{Endpoint: "http://127.0.0.1:8080", SourceHandle: "sagashop-order", BearerToken: leakToken})
	if err != nil {
		t.Fatal(err)
	}
	_, heartbeat := newHeartbeatFixture(t, otlp.HeartbeatConfig{Endpoint: "http://127.0.0.1:8080", SourceHandle: "sagashop-order", BearerToken: leakToken})

	// Each holds a mutex, so it is printed through a pointer: at the top
	// level fmt prints the pointed-to struct's fields.
	assertPrintsRedacted(t, "*TraceExporter", trace)
	assertPrintsRedacted(t, "*CompletenessExporter", completeness)
	assertPrintsRedacted(t, "*CompletenessHeartbeat", heartbeat)
	for name, value := range map[string]any{"TraceExporter": trace, "CompletenessExporter": completeness, "CompletenessHeartbeat": heartbeat} {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("json.Marshal(%s): %v", name, err)
		}
		assertNoLeak(t, name+" JSON", string(encoded))
		assertLogsRedacted(t, name, value)
	}
}

func TestRedactedExportersStillPresentTheBearerToken(t *testing.T) {
	server, seen := bearerSentinel(t)
	exportBoth(t, server, leakToken)
	requests := seen()
	if len(requests) != 2 {
		t.Fatalf("requests = %+v", requests)
	}
	for _, request := range requests {
		if request.authorization != "Bearer "+leakToken {
			t.Fatalf("%s Authorization = %q", request.path, request.authorization)
		}
	}
}
