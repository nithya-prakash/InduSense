# InduSense — Industrial IoT Monitoring Platform

**Why it exists:** A factory's machines send a steady stream of sensor readings, and a problem has to become an alert that someone owns before it becomes downtime. InduSense spots those problems in real time without losing messages on the way.

[![CI](https://github.com/nithya-prakash/InduSense/actions/workflows/ci.yml/badge.svg)](https://github.com/nithya-prakash/InduSense/actions/workflows/ci.yml)

Event-driven monitoring for a fictional German manufacturer: sensor telemetry over MQTT and Kafka, rule-based, statistical and Isolation Forest anomaly detection, alerts and incidents, a live Next.js dashboard. Python (FastAPI), a C#/.NET MQTT monitor, PostgreSQL, InfluxDB, Redis, Kubernetes/Helm.

![Dashboard demo](docs/media/dashboard-demo.gif)
![Alert workflow demo](docs/media/alert-workflow-demo.gif)
![Terminal demo](docs/media/terminal-demo.gif)

## Results

All numbers: one laptop, Docker Desktop. Full log in [docs/verification.md](docs/verification.md).

| What | Result | Source |
|---|---|---|
| Tests | 148 passed, 8 skipped (131 unit, 6 contract, 8 integration, 3 e2e), fresh volumes | `make unit-test` and the other test targets, 13 Oct 2026 |
| Kubernetes | 15 pods Ready on kind; seed, simulator, alerts and Prometheus counters verified | [docs/verification.md](docs/verification.md) |
| Argo CD (GitOps) | Chart synced from Git and Healthy on kind; a change made by hand was reverted in 2 s; a pushed change was applied in 5 s and rolled back with `git revert` | [docs/verification.md](docs/verification.md#argo-cd-v367-core-kind-v0240-node-v1343) |
| Dashboard load | 50 VUs, 5,416 requests, 0% failed, p95 65 ms | k6 `dashboard-read-load.js` |
| WebSockets | 250/250 sessions connected and closed cleanly, 2 runs (after a server fix, see verification log) | k6 `websocket-scale.js` |
| Rate limit | 30 of 60 logins rejected with 429 (limit 30/min) | k6 `auth-rate-limit.js` |
| Alert latency | MQTT to alert in REST API: mean 74 ms, p95 250 ms (n=8) | [FINAL_REPORT](eval/results/FINAL_REPORT.md), earlier run |
| Throughput | stream-processor ceiling 385 msg/s per instance; 127,374-message burst, zero loss | [FINAL_REPORT](eval/results/FINAL_REPORT.md), earlier run |
| Ingestion throughput | 1,500 msg/s for 45 s: 0 of 63,760 lost (was 7–17% lost); about 2,100 msg/s before it falls behind | [docs/verification.md](docs/verification.md#ingestion-throughput-compose-one-laptop) |
| CI | last run on `main` (12 Sep 2026): all jobs passed | GitHub Actions |
| .NET MQTT monitor | 69 C# tests pass; live: received all 42,332 messages the simulator published, 0 invalid, same rules as ingestion (shared case file) | [monitor-dotnet/README.md](monitor-dotnet/README.md) |
| Grafana | 31 of 32 dashboard queries return data under load; the other is "Failed messages", empty when nothing fails | [docs/verification.md](docs/verification.md) |
| Dependencies | `pip-audit` clean for all 8 requirement files; frontend lint and build pass | [docs/verification.md](docs/verification.md) |

## Architecture

```text
Simulator ─MQTT→ Mosquitto → Ingestion ─→ Kafka ─┬→ Stream processor → InfluxDB (+Redis dedup)
                                                 ├→ Anomaly detector (rules, EWMA z-score, Isolation Forest)
                                                 └→ Alert service → PostgreSQL (alerts, incidents)
                                         FastAPI REST + WebSocket → Next.js dashboard
                                         Prometheus + Grafana + Jaeger
```

Delivery is at-least-once with idempotent consumers; the gaps are listed in [docs/delivery-semantics.md](docs/delivery-semantics.md).

## Quickstart

```bash
make setup && make up     # infra, migrations, services, frontend (health-checked)
make seed                 # demo data: 4 factories, 200 devices, 1000 sensors, 5 alert rules
make simulate-docker      # generate MQTT traffic
```

Dashboard http://localhost:3000, API http://localhost:8080 (Swagger at `/docs`), Kafka UI :8089. Demo login `admin@musterfabrik-gmbh.de` / `ChangeMe123!` (local development only). Tests: `make unit-test contract-test integration-test e2e-test`. Run e2e on fresh volumes (`make clean` first).

## Kubernetes

Helm chart in `infrastructure/helm/indusense`, images loaded locally. The exact kind commands and observed results are in [docs/verification.md](docs/verification.md).

Argo CD can deploy the same chart from this repository and keep the cluster in step with `main` (`kubectl apply -n argocd -f infrastructure/argocd/`). The Application syncs every push, reverts changes made by hand in the cluster (self-heal) and deletes what the chart no longer renders (prune). Its project allows only this repository and the `indusense` namespace. The migrate and Kafka-topics jobs carry Argo CD's own hook annotation: Argo CD cannot tell an install from an upgrade and would run their Helm `pre-upgrade` hook before every sync, the first one included, so the first sync hung, waiting for a Postgres that it had not created yet.

## Grafana and alerting

Five dashboards are provisioned (IoT, Kafka, Platform, Anomaly & Alerting, Overview); Grafana runs on :3001 under Compose. Rules, thresholds, severities, cooldown, escalation and the incident workflow: [docs/alerting.md](docs/alerting.md).

## Evaluation

Isolation Forest was written from scratch; design and results in [docs/ANOMALY-DETECTION.md](docs/ANOMALY-DETECTION.md). End-to-end evaluation (loss, latency, failure injection): [eval/results/FINAL_REPORT.md](eval/results/FINAL_REPORT.md).

## Go to Python rewrite

The backend was first built in Go (phases 1–16), then rewritten service by service in Python so the author can read and defend all of it. Each service was verified against real infrastructure before its Go code was removed. No Go remains. Details: [docs/phases/17-python-rewrite.md](docs/phases/17-python-rewrite.md); per-phase notes in [docs/phases/](docs/phases/README.md).

## Limitations

- Single-machine measurements only; no multi-node or cloud run.
- Kubernetes checked on kind only. Ingress, persistence across restart, rolling upgrades and multi-node behaviour are unverified.
- Argo CD was checked on kind against a local Git server holding these commits, not against GitHub, with the images loaded into the node rather than pulled from a registry. Every sync re-runs the migrate and Kafka-topics jobs (both safe to repeat), so a sync takes about a minute to finish.
- While the stack starts, several containers are OOM-killed at their memory limits (for example the API at 128 MiB) before they settle; the limits have not been tuned.
- The "Failed messages per service" Grafana panel is empty when no messages fail; that is expected, not a broken panel.
- Delivery is at-least-once; a duplicate arriving after the dedup TTL (default 3600 s) is processed again.
- One ingestion instance keeps up with about 2,100 messages/s on this laptop; above that, Mosquitto drops messages for it (25% at 3,000/s). More ingestion instances would need MQTT shared subscriptions, which are not set up. Each rate was measured once or twice.
- Data is simulated; no real sensors.
- The last run on `main` is from 12 Sep 2026; the October changes were validated on a pull request branch, not yet on `main`.

## Repository

`services/` five Python services · `monitor-dotnet/` C# MQTT monitor · `shared/` common code and the shared validation cases · `simulator/` · `frontend/` · `migrations/` · `infrastructure/` (Helm, Argo CD, Grafana, Prometheus) · `load-tests/` (k6) · `tests/` · `eval/` · `docs/`
