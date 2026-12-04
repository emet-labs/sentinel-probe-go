package otlp_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emet-labs/sentinel-probe-go/emission"
	modelv1 "github.com/emet-labs/sentinel-probe-go/gen/sentinel/model/v1"
	"github.com/emet-labs/sentinel-probe-go/otlp"
	"go.opentelemetry.io/otel/trace"
)

// refusedBearerTokens is the table every Probe SDK refuses (#705). Go has no
// null string, so "" means absent and is not here.
var refusedBearerTokens = []string{"  ", "two words", "a=b", "===", "tok\r\nx-evil: 1"}

// capturedRequest is one request's path and the headers a bearer test reads.
type capturedRequest struct {
	path, authorization, sourceHandle string
}

func bearerSentinel(t *testing.T) (*httptest.Server, func() []capturedRequest) {
	t.Helper()
	var mu sync.Mutex
	var seen []capturedRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, capturedRequest{
			path:          r.URL.Path,
			authorization: r.Header.Get("Authorization"),
			sourceHandle:  r.Header.Get(otlp.SourceHandleHeader),
		})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return server, func() []capturedRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]capturedRequest(nil), seen...)
	}
}

// exportBoth sends one span through a ProbeTracer and one completeness
// signal through a Manual heartbeat, both against server.
func exportBoth(t *testing.T, server *httptest.Server, token string) {
	t.Helper()
	tracer := emission.NewProbeTracer(emission.Options{
		TracerName:   "probe.test",
		Endpoint:     server.URL,
		SourceHandle: "sagashop-order",
		BearerToken:  token,
		Async:        emission.AsyncOptions{Synchronous: true},
	})
	start := time.Unix(1_700_000_000, 0).UTC()
	_, span := tracer.Tracer.Start(context.Background(), "sagashop.order.ship.requested",
		trace.WithTimestamp(start),
		trace.WithAttributes(contractAttrs("01f0c0ffee-ship", 2, 4, "01f0c0ffee-charge")...))
	span.End(trace.WithTimestamp(start.Add(time.Millisecond)))
	if err := tracer.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	allocator, heartbeat := newHeartbeatFixture(t, otlp.HeartbeatConfig{
		Endpoint:     server.URL,
		SourceHandle: "sagashop-order",
		BearerToken:  token,
	})
	if _, err := allocator.Allocate(); err != nil {
		t.Fatal(err)
	}
	reports := heartbeat.Report(context.Background())
	if len(reports) != 1 || !reports[0].Accepted {
		t.Fatalf("reports = %+v", reports)
	}
}

func TestNoBearerTokenSendsNoAuthorization(t *testing.T) {
	server, seen := bearerSentinel(t)
	exportBoth(t, server, "")
	requests := seen()
	if len(requests) != 2 {
		t.Fatalf("requests = %+v", requests)
	}
	for _, request := range requests {
		if request.authorization != "" {
			t.Fatalf("%s sent Authorization %q", request.path, request.authorization)
		}
	}
}

func TestBearerTokenReachesTracesAndLogs(t *testing.T) {
	server, seen := bearerSentinel(t)
	exportBoth(t, server, " probe-token ")
	requests := seen()
	paths := map[string]bool{}
	for _, request := range requests {
		paths[request.path] = true
		if request.authorization != "Bearer probe-token" {
			t.Fatalf("%s Authorization = %q", request.path, request.authorization)
		}
		if request.sourceHandle != "sagashop-order" {
			t.Fatalf("%s source handle = %q", request.path, request.sourceHandle)
		}
	}
	if len(requests) != 2 || !paths["/v1/traces"] || !paths["/v1/logs"] {
		t.Fatalf("requests = %+v", requests)
	}
}

func TestCompletenessExporterSendsEveryB64tokenCharacter(t *testing.T) {
	server, seen := bearerSentinel(t)
	exporter, err := otlp.NewCompletenessExporter(otlp.CompletenessExport{
		Endpoint:     server.URL,
		SourceHandle: "sagashop-order",
		BearerToken:  "a-b.c_d~e+f/g==",
	})
	if err != nil {
		t.Fatal(err)
	}
	signal := otlp.BuildCompletenessSignal(otlp.CompletenessFields{SequenceEpoch: 1})
	if err := exporter.Export(context.Background(), signal); err != nil {
		t.Fatal(err)
	}
	if requests := seen(); len(requests) != 1 || requests[0].authorization != "Bearer a-b.c_d~e+f/g==" {
		t.Fatalf("requests = %+v", requests)
	}
}

func TestInvalidBearerTokensAreRefusedWithoutEchoingThem(t *testing.T) {
	allocator, err := emission.NewSequenceAllocator(emission.SequenceOptions{Now: (&heartbeatClock{}).now})
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range refusedBearerTokens {
		t.Run(fmt.Sprintf("%q", token), func(t *testing.T) {
			_, traceErr := otlp.NewTraceExporter(otlp.TraceConfig{
				Endpoint: "http://127.0.0.1:1", SourceHandle: "h", BearerToken: token,
			})
			_, heartbeatErr := otlp.NewCompletenessHeartbeat(otlp.HeartbeatConfig{
				Source: allocator, Endpoint: "http://127.0.0.1:1", SourceHandle: "h", BearerToken: token,
			})
			_, logsErr := otlp.NewCompletenessExporter(otlp.CompletenessExport{
				Endpoint: "http://127.0.0.1:1", SourceHandle: "h", BearerToken: token,
			})
			for name, err := range map[string]error{"trace": traceErr, "heartbeat": heartbeatErr, "logs": logsErr} {
				var refusal *otlp.Refusal
				if !errors.As(err, &refusal) || refusal.Reason != "invalid-bearer-token" {
					t.Fatalf("%s: err = %v", name, err)
				}
				if strings.TrimSpace(token) != "" && strings.Contains(err.Error(), strings.TrimSpace(token)) {
					t.Fatalf("%s: refusal echoes the token: %v", name, err)
				}
			}
			panicked := func() (message string) {
				defer func() { message = fmt.Sprint(recover()) }()
				emission.NewProbeTracer(emission.Options{
					TracerName: "probe.test", Endpoint: "http://127.0.0.1:1", SourceHandle: "h", BearerToken: token,
				})
				return ""
			}()
			if !strings.Contains(panicked, "invalid-bearer-token") {
				t.Fatalf("NewProbeTracer panic = %q", panicked)
			}
		})
	}
}

func TestBearerTokenBesideACustomSendIsRefused(t *testing.T) {
	allocator, err := emission.NewSequenceAllocator(emission.SequenceOptions{Now: (&heartbeatClock{}).now})
	if err != nil {
		t.Fatal(err)
	}
	_, err = otlp.NewCompletenessHeartbeat(otlp.HeartbeatConfig{
		Source:      allocator,
		Send:        func(context.Context, *modelv1.ProducerCompletenessSignal) error { return nil },
		BearerToken: "probe-token",
	})
	var refusal *otlp.Refusal
	if !errors.As(err, &refusal) || refusal.Reason != "bearer-token-unused" || strings.Contains(err.Error(), "probe-token") {
		t.Fatalf("err = %v", err)
	}
}
