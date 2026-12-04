# Changelog

## Unreleased

### Added

- `otlp.TakeSealedEpoch` and `otlp.SaveSealedEpoch` keep the sealed Sequence Epoch in a file
  across a clean restart, so it needs no `rearm-activation` (EME-532).

### Changed

- `Receiver.Await` treats a remaining Transport Budget under 1 ms as elapsed: it arms no
  `DecisionTimer` and returns missing-decision at once, as every Probe SDK does (#536).

## 0.2.0 - 2026-12-03

Pre-MVP milestone 1.

### Breaking

- The Connect transport is removed (#462). Sentinel serves no `SentinelDecisionService.Decide`
  RPC; the enforcement gate reads each DecideResponse from the OTLP log receiver (ADR-0040).
  - `client.NewSentinelClient`, `client.TransportOptions` and the package-level
    `client.DecideFunc(probev1connect.SentinelDecisionServiceClient)` are removed. The method
    `(*ProbeClient).DecideFunc()` is unchanged: it reads the receiver installed with
    `SetDecisions`, and without one it returns an error so the gate applies its fail mode.
  - The generated `probev1connect` package is no longer emitted: `buf.gen.go.yaml` drops the
    `buf.build/connectrpc/go` plugin, and `tools/generate-go-sdk.sh` now wipes `sdk/go/gen`
    before generating so a stale copy cannot linger.
  - `enforcement` no longer renders a `connect-<code>: …` audit reason; such an error is a
    `transport-error: …` like any other.
  - The `connectrpc.com/connect` dependency is removed from `go.mod`.
