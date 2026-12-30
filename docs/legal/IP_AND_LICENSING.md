# IP & Licensing — chronos-sched

## License posture

- **Code:** MIT (see `LICENSE`). The open core is fully usable standalone;
  that is a deliberate counter-positioning choice, not an accident.
- **Module path:** `github.com/creova-gif/chronos-sched`.

## Original IP inventory (what is ours)

| Asset | Nature | Location |
|---|---|---|
| Deterministic event-sourced DAG engine (Step/Fold/fencing model) | Original implementation | `internal/engine` |
| Timeline fork/diff/merge algorithms | Original implementation | `internal/engine/{fork_diff,merge}.go` |
| Flight-recorder bundle format + canonical checksum | Original format spec | `internal/export/bundle.go`, ADR-007 |
| Signed attestation scheme (layered verification report) | Original design | `internal/export/attest.go`, ADR-017 |
| Chrome-trace/Perfetto renderer for event streams | Original implementation | `internal/export/trace.go` |
| Tenant-isolated runtime + idempotency + quota middleware | Original implementation | `internal/runtime` |

These are original implementations of known techniques — no patent claims are
made or implied; the moat is execution depth + the verification standard, not
legal exclusivity.

## Third-party dependencies

See `go.mod`. Notable: `modernc.org/sqlite` (BSD-style — enables CGO-free
static binary, a load-bearing choice for the zero-infra moat),
`github.com/charmbracelet/bubbletea` + `mattn/go-isatty` (TUI). All are
permissively licensed; verify `go.sum` on dependency bumps (Dependabot is on).

## Data rights

- The product collects **no telemetry** today. Journal data lives in the
  operator's own SQLite file; bundles are exported explicitly by the operator.
- Any future cross-tenant analytics (MOAT-RUN-INTEL) requires explicit opt-in
  and tenant-local defaults — see `docs/moat-register.yaml` before building.
- Attestation keys are operator-generated and operator-held; we never custody
  customer signing keys.

## Commercialization boundary

Open (MIT): engine, journal, replay, bundles+attestation, verify CLI, TUI,
web console, Go SDK. Reserved commercial surface (not built): hosted control
plane, verification trust roots, managed HA beyond active-standby.
