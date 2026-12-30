# Evaluation Methodology — chronos-sched

## Rules

1. **Measured or it didn't happen.** Every performance/reliability claim must
   name the benchmark/test that produced it, the environment, and the date.
2. **No fabricated comparisons.** Claims about competitors require either a
   reproduced baseline or are stated as analysis, not measurement.
3. **Distinguish result classes:** `synthetic` (micro-benchmark), `laboratory`
   (e2e harness on one machine), `pilot` (real deployment), `production`
   (customer telemetry). Nothing below claims past `laboratory`.
4. **Determinism is a correctness gate**, not a benchmark: `go test -race`
   chaos/crash suites must pass before any perf number is recorded.
5. Benchmarks run on the developer's machine; variance is expected — record
   p50/p95/p99, never single values alone.

## How to reproduce the baselines

```bash
go test -run '^$' -bench BenchmarkSchedule100TaskDAG -benchtime 50x ./internal/engine
go test -run '^$' -bench BenchmarkSQLiteWALDispatchAndComplete -benchtime 200x ./internal/store/sqlite
go test -run '^$' -bench . ./internal/runtime
go test -race -count=1 ./...     # full correctness gate incl. chaos/crash e2e
```

## Correctness evidence suite (the moat's proof surface)

| Claim | Evidence |
|---|---|
| Deterministic replay | `engine.VerifyReplay` + `TestExportImportBundleRoundTrip` |
| Bundle tamper-evidence | `TestVerifyBundleTamperedChecksum`, `TestInspectBundleReport` |
| Attestation provenance | `TestSignedBundleRoundTrip`, `TestVerifyBundleSignatureRejects`, CLI e2e `verify` steps |
| Worker SIGKILL recovery <5s | `TestE2EWorkerSIGKILLRecoveryUnder5Seconds` |
| 50% fleet loss + live fork | `TestChaosConcurrentWorkersKillAndLiveFork` |
| Tenant isolation | `internal/runtime/tenant_isolation_test.go` |
| At-least-once honesty | `TASK_OUTCOME_AMBIGUOUS` events, no exactly-once claims in README |
