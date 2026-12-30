# Competitive Benchmarks — chronos-sched

Methodology: `docs/evaluation/EVALUATION_METHODOLOGY.md`. All numbers below
are `laboratory` class — reproducible local runs, not production telemetry.

## Measured baselines

| Benchmark | Metric | 2026-12-10 (darwin/arm64, Go 1.26) | Prior record (Apple M5, 2026-11) |
|---|---|---|---|
| `BenchmarkSchedule100TaskDAG` (50x) | schedule+fold 100-task DAG | **1.466 ms/op (~14.7 µs/task)** | 1.14–2.02 ms |
| `BenchmarkSQLiteWALDispatchAndComplete` (200x) | lease+commit+complete+checkpoint | **p50 0.204 ms, p95 2.60 ms, p99 5.78 ms** | p50 0.118 ms, p95 0.313 ms, p99 0.455 ms |
| `TestE2EWorkerSIGKILLRecoveryUnder5Seconds` | OS SIGKILL detection+recovery | **<5s** (1s heartbeat, 3s lease TTL) | <5s |
| `BenchmarkRateLimitMiddlewareAllow` | middleware overhead | 465 µs/op, 5.7 KB, 23 allocs | — |
| `BenchmarkCoordinatorReadyzAndSecurityHeaders` | readyz+headers path | 198 µs/op | — |

> Note: this run's p95/p99 WAL percentiles are noisier than the prior record —
> local machine variance (filevault/fsync jitter). p50 is stable across runs;
> treat tail numbers as directional, not contractual.

## Comparison posture (analysis, not yet measured)

| Alternative | Structural cost floor | Verification capability |
|---|---|---|
| Temporal | Postgres/Cassandra + visibility store + 4 services | No deterministic run replay; history for debugging only, not cryptographic verification |
| Airflow | Metadata DB + scheduler + workers | No signed run evidence; XCom/log scraping is not verification |
| Argo Workflows | Kubernetes + etcd + controller | Status CRDs are assertive records, not replay-proven |
| **chronos-sched** | **1 binary + SQLite WAL file** | **Signed, checksum, replay-proven bundles (`chronos verify`)** |

*To become evidence: reproduce a Temporal/Airflow equivalent pipeline and
measure cost-per-run + verification capability. Tracked as eval gap in
`docs/moat-register.yaml` (MOAT-COST-EFC, MOAT-VERIFY-STD).*
