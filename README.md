# Sub-10ms Global Feature Flags

**Candidate:** Rohit Tawade  
**Challenge:** Serve 1M feature-flag evaluations per second worldwide, with updates propagating in under 2 seconds and zero regional outages if a cloud region fails.  
**Deliverable:** System design document

---

## 1. Executive summary

The core decision is to **never evaluate a flag over the network on the request path**.

Every application process embeds a lightweight SDK with an in-memory, immutable snapshot of flag rules. Evaluation is a local hash-map lookup plus deterministic bucketing: typically **microseconds**, not milliseconds. The hard problem therefore moves from read latency to **safe, fast, global distribution of small rule changes**.

Design in one line:

> A strongly consistent control plane publishes versioned, signed flag snapshots to a multi-region distribution layer; SDKs stream deltas, atomically swap immutable snapshots, evaluate locally, and keep serving the last known good snapshot through any regional or network failure.

This gives:

- **Evaluation latency:** p99 well under 10 ms, normally < 0.1 ms in-process.
- **Throughput:** 1M evaluations/sec is trivially partitioned across application instances; no central read bottleneck.
- **Propagation:** push-based streaming with a 2-second SLO, backed by polling and CDN snapshot fallback.
- **Regional failure:** data plane has no dependency on a single region; SDKs fail static on last known good config.
- **Safety:** versioning, signing, staged rollout, automatic rollback, audit log, and kill switches.

---

## 2. Requirements and assumptions

### Functional requirements

1. Create, update, archive feature flags.
2. Target by environment, user/account attributes, percentage rollout, allow/deny lists, geography, app version, and custom segments.
3. Support boolean flags first; design extends to string/number/JSON variants.
4. Deterministic evaluation: same user + flag + salt gives same bucket during a rollout.
5. SDKs for backend services, web, and mobile. Backend is the primary path for 1M evals/sec.
6. Audit every change: who, what, before/after, reason, approval.
7. Emergency kill switch per flag and per environment.

### Non-functional requirements

| Requirement | Target |
|---|---:|
| Evaluation throughput | 1,000,000 evals/sec globally |
| Evaluation latency | p99 < 10 ms; design target p99 < 1 ms local |
| Update propagation | p99 < 2 seconds from publish to SDKs |
| Availability of evaluation | 99.99%+; no regional outage from one cloud region failure |
| Consistency | Eventual for data plane; monotonic versions; no rollback to older version |
| Durability | No acknowledged flag change is lost |
| Freshness visibility | Operators can see version, propagation lag, SDK fleet adoption |

### Assumptions

- Flag count is moderate: 1k–100k flags per environment. Rules are small compared with user data.
- Evaluation context is supplied by caller; SDK does not fetch user profiles.
- Most evaluations are server-side. Browser/mobile use same model with CDN-delivered snapshots and stricter payload limits.
- A flag change is rare compared with evaluations: write:read ratio is extremely low. Optimise reads and distribution, not write throughput.

---

## 3. Capacity estimation

### Evaluation path

1M evals/sec sounds large for a central API, but small when local:

- If average app instance does 1,000 evals/sec, need 1,000 instances.
- If average instance does 10,000 evals/sec, need 100 instances.
- Each evaluation: map lookup, rule match, MurmurHash/xxHash bucket, return variant. At ~1–5 microseconds CPU, 1M/sec needs roughly 1–5 CPU cores globally for hashing logic, spread across the fleet.

Conclusion: **do not build a central evaluation service**. It would add network latency, tail latency, cost, and a regional failure domain for no benefit.

### Snapshot size

Assume 10,000 flags, average compiled rule size 500 bytes:

- Raw snapshot ≈ 5 MB.
- Compressed with zstd/gzip ≈ 0.5–1.5 MB depending on repetition.
- Delta for one flag change ≈ a few KB.

SDK memory: two snapshots during atomic swap ≈ 10 MB raw worst case. Acceptable for backend; for edge/browser, send environment/project-scoped subsets.

### Propagation fan-out

Assume 10,000 SDK instances connected by streaming:

- One delta of 2 KB to 10,000 SDKs = 20 MB egress per change.
- Even 100 changes/day = 2 GB/day fan-out. Negligible.
- Connection count is the real scaling unit: 10k–100k long-lived streams, handled by regional gateway fleets with horizontal scaling.

---

## 4. Architecture

```mermaid
flowchart LR
  Admin[Admin UI / API / Terraform] --> CP[Control Plane API]
  CP --> DB[(Strongly consistent DB<br/>flag definitions + audit)]
  CP --> Publisher[Snapshot Publisher]
  Publisher --> Log[Versioned change log<br/>Kafka / Kinesis / PubSub]
  Log --> R1[Region A distribution]
  Log --> R2[Region B distribution]
  Log --> R3[Region C distribution]
  R1 --> CDN[CDN snapshot store<br/>signed immutable versions]
  R2 --> CDN
  R3 --> CDN
  R1 --> SDK1[SDK in app instances]
  R2 --> SDK2[SDK in app instances]
  R3 --> SDK3[SDK in app instances]
  SDK1 --> Eval[Local evaluation<br/>in-memory snapshot]
  SDK2 --> Eval
  SDK3 --> Eval
  Eval --> Metrics[Exposure + health metrics<br/>async, sampled]
  Metrics --> Obs[Observability / SLO dashboards]
```

### Components

#### 4.1 Control plane

- Stateless API behind load balancer, deployed in at least 3 regions, active-passive or active-active with single-writer semantics per environment.
- Stores flag definitions, targeting rules, segments, approvals, audit events.
- Database choice: PostgreSQL with synchronous standby / Aurora Global / Spanner-class store. Flag writes are low volume; correctness and auditability matter more than write scale.
- Every publish creates a new immutable `config_version` for the environment. Versions are monotonic integers plus content hash.

#### 4.2 Snapshot publisher

- Compiles human rules into an evaluation-optimised representation:
  - flag key → rules, variations, rollout buckets, salt, prerequisites, kill-switch state.
  - Precompute segment membership logic where possible; keep attribute predicates simple and fast.
- Validates schema, prerequisite cycles, percentage totals, duplicate keys, payload size.
- Signs snapshot/delta with Ed25519. SDK verifies signature before applying.
- Writes immutable snapshot to object storage + CDN: `snapshots/{env}/{version}.json.zst`, plus `latest` pointer per region.
- Emits delta event to change log with `from_version`, `to_version`, changed flags, hash, signature.

#### 4.3 Regional distribution layer

Each region has:

- Stream gateways (gRPC server-streaming / WebSocket / SSE) for SDK delta push.
- Snapshot cache backed by object storage/CDN.
- Health and adoption reporting endpoint.

SDK connects to nearest healthy region. If that region fails, SDK reconnects to next region with jittered backoff. Evaluation never blocks on reconnect.

#### 4.4 SDK data plane

SDK responsibilities:

1. On startup: load last known good snapshot from local disk cache if present; evaluate immediately; then fetch latest snapshot.
2. Maintain streaming connection for deltas; fallback to polling every 5–15 seconds with ETag/`If-None-Match` if streaming unavailable.
3. Apply delta only if `to_version > current_version`, signature valid, hash matches. Build new immutable snapshot off to the side, then atomic pointer swap.
4. Evaluate locally with no locks on read path: read current snapshot reference, lookup flag, evaluate rules, deterministic bucket.
5. Emit async metrics: evaluation counts by flag/variation, snapshot version, propagation lag, errors. Sample exposure events; never block evaluation on telemetry.
6. Fail static: on any fetch/stream failure, keep serving last known good. If no snapshot ever loaded, return caller-supplied default and report unhealthy.

---

## 5. Evaluation algorithm

```text
evaluate(flag_key, context, default):
  snapshot = current_snapshot_atomic_read()
  flag = snapshot.flags.get(flag_key)
  if flag is missing or flag.kill_switch_on:
      return default / off variation

  for rule in flag.rules_in_priority_order:
      if rule matches context attributes:
          return rule.variation

  bucket = hash(flag.salt + flag_key + context.bucketing_key) % 10000
  return variation whose cumulative rollout range contains bucket
```

Details:

- Bucketing key: user ID, account ID, device ID, or anonymous ID depending on flag config. Consistent hashing prevents flicker when percentage increases: users already in 10% stay in when rollout grows to 20% if ranges expand monotonically.
- Use 10,000 buckets for 0.01% rollout granularity.
- Attribute matching supports eq/neq/in/not-in, numeric/date comparisons, semver comparison, regex with timeout/size limits, geo and segment membership.
- Prerequisites: flag A depends on flag B; evaluate B first with cycle detection at publish time and depth limit at runtime.
- Evaluation must be pure and allocation-light. Precompile regexes and rule structures at snapshot load, not per evaluation.

Latency budget:

| Step | Typical cost |
|---|---:|
| Snapshot reference read | nanoseconds |
| Hash-map lookup | < 1 µs |
| Rule matching | 1–10 µs |
| Hash bucketing | < 1 µs |
| Total | < 0.1 ms typical, p99 < 1 ms |

This leaves huge headroom under the 10 ms requirement, even on loaded hosts.

---

## 6. Update propagation under 2 seconds

Propagation path and budget:

| Stage | Budget |
|---|---:|
| Control plane commit + publish event | 100 ms |
| Snapshot compile + sign + store | 200 ms |
| Cross-region change-log replication | 300 ms |
| Regional gateway fan-out | 200 ms |
| SDK receive + verify + atomic swap | 100 ms |
| Safety margin / retries | 1,100 ms |
| **Total** | **< 2,000 ms p99** |

Mechanisms:

1. **Push first:** long-lived gRPC/WebSocket/SSE streams. Delta is tiny; gateways fan out immediately.
2. **Polling fallback:** SDK polls regional endpoint every 5 sec normally, 1 sec for 30 sec after reconnect. Polling alone is not the primary 2-sec path.
3. **CDN snapshot fallback:** if stream and regional API fail, SDK fetches signed snapshot from CDN/object storage in another region.
4. **Version vectors in heartbeat:** SDK reports current version; gateway can push missing deltas or instruct full snapshot fetch if gap too large.
5. **No head-of-line blocking:** per-connection bounded queues. Slow SDK is disconnected and resyncs from snapshot rather than delaying others.

Ordering: SDKs apply only monotonic versions. If delta `v42` arrives before `v41`, SDK requests missing delta or full snapshot `v42`; it never applies out of order and never goes backwards.

---

## 7. Regional failure and availability

Failure cases:

| Failure | Behaviour |
|---|---|
| One cloud region down | SDKs keep evaluating from memory; streams reconnect to another region; control plane fails over; no evaluation outage |
| Control plane down | Existing flags keep evaluating; changes pause; kill switch via pre-signed emergency path / secondary region |
| Change log lag | SDKs serve slightly stale config; lag alerts fire; polling/CDN fallback catches up |
| Bad flag publish | Validation, staged rollout, canary SDK cohort, automatic rollback to previous version as new version |
| SDK host restart | Disk cache loads last known good instantly; then syncs latest |
| Network partition | Partitioned SDKs fail static; on heal, version check resyncs; monotonic versions prevent split-brain rollback |
| CDN/object store issue | Streaming deltas continue; regional caches serve snapshots |

Key principle: **availability of evaluation is decoupled from availability of change**. A region failure may delay new flag changes; it must not change answers for existing evaluations or take down product traffic.

Multi-region layout:

- Minimum 3 regions across continents, e.g. ap-south-1 / Mumbai, eu-west-1 / Ireland, us-east-1 / N. Virginia, adjusted to user base.
- Distribution layer active-active in all regions.
- Control plane single-writer per environment with automated failover; writes are rare, so failover RTO of minutes is acceptable, RPO zero for acknowledged writes.
- Snapshots replicated to object storage in every region plus CDN.

---

## 8. Consistency model

- **Writes:** linearisable per environment through control plane DB transaction. Publish is atomic: definition + audit + version increment in one transaction, then outbox pattern emits change event.
- **Reads/evaluations:** eventual consistency across SDK fleet, bounded by propagation SLO. Two users may briefly see different variations during the <2 sec window; acceptable for feature flags and explicitly documented.
- **Monotonic reads per SDK:** an SDK never moves to an older version.
- **Deterministic bucketing:** same context sees stable variation for a given version; rollout increases are monotonic for included users.
- **Kill switch:** treated as highest-priority publish; still versioned and signed. For true emergencies, SDKs also accept a separately signed kill-switch delta on a priority stream.

If a use case needs strict consistency, e.g. billing entitlement or security revocation, it should not rely solely on feature flags; use authoritative service check. Flags are for rollout and experimentation, not access control.

---

## 9. Data model

```json
{
  "environment": "production",
  "version": 42,
  "published_at": "2026-12-21T08:00:00Z",
  "flags": {
    "new_checkout": {
      "salt": "nc-2026-12",
      "kill_switch": false,
      "variations": ["off", "on"],
      "rules": [
        {"if": {"country": {"in": ["IN"]}, "app_version": {"semver_gte": "5.2.0"}},
         "rollout": {"bucket_by": "user_id", "weights": {"off": 9000, "on": 1000}}}
      ],
      "default_rollout": {"bucket_by": "user_id", "weights": {"off": 10000, "on": 0}}
    }
  },
  "content_hash": "sha256:...",
  "signature": "ed25519:..."
}
```

Storage:

- Relational DB: projects, environments, flags, rules, segments, users/roles, approvals, audit log.
- Object storage: immutable snapshots and deltas by version.
- Change log: publish events for distribution and replay.
- Metrics store: evaluation counts, exposure events, SDK version adoption, propagation lag histograms.

---

## 10. APIs

Control plane:

```http
POST /v1/projects/{project}/environments/{env}/flags
PATCH /v1/flags/{flag_key}
POST /v1/flags/{flag_key}/publish        # creates new config version
POST /v1/flags/{flag_key}/kill-switch
GET  /v1/flags/{flag_key}/audit
```

Distribution:

```http
GET /v1/stream?env=production&since_version=41     # SSE/gRPC/WebSocket deltas
GET /v1/snapshots/production/latest               # signed snapshot, ETag = version+hash
GET /v1/snapshots/production/42
POST /v1/sdk/heartbeat                            # version, region, SDK version, lag
```

SDK:

```python
client = FeatureFlags(sdk_key=..., environment="production")
enabled = client.bool_variation("new_checkout", context, default=False)
```

SDK keys are environment-scoped, read-only for data plane, rotatable, and never allow flag mutation. Server SDK keys differ from browser/mobile keys; client-side snapshots contain only flags marked client-visible, with no sensitive targeting data.

---

## 11. Security

- TLS everywhere; mTLS optional for server SDKs in regulated environments.
- Signed snapshots/deltas; SDK pins public keys with rotation support.
- RBAC: viewer, editor, approver, admin. Production publish can require approval and reason/ticket link.
- Audit log immutable and exported to SIEM.
- Secrets in KMS/Secrets Manager; SDK keys hashed at rest; instant revocation.
- Attribute privacy: evaluation context stays in app process. Telemetry sends flag key, variation, version, coarse dimensions; user IDs hashed/sampled only if exposure analysis requires it and consent allows.
- Abuse controls: rate limits on control plane, payload size limits, regex complexity limits, publish validation to prevent ReDoS or snapshot bloat.
- Supply chain: signed SDK releases, SBOM, dependency scanning.

---

## 12. Observability and SLOs

Golden signals per component plus flag-specific metrics:

- Evaluation: count, latency histogram, default-return rate, unknown-flag rate.
- Propagation: publish-to-gateway lag, gateway-to-SDK lag, SDK version adoption %, stale SDK count by version age.
- Distribution: connected streams per region, disconnects, delta fan-out latency, snapshot fetch errors.
- Control plane: publish success/failure, validation failures, approval latency.
- Business safety: error rate and latency by flag variation to detect bad rollout; automatic rollback triggers.

SLOs and alerts:

| SLO | Alert |
|---|---|
| p99 propagation < 2 sec | Page if p99 > 2 sec for 5 min or any SDK stale > 60 sec at scale |
| Evaluation p99 < 10 ms | Ticket/page depending on default-return rate |
| Default-return rate < 0.1% | Page if spike after publish |
| SDK fleet on latest version > 99% within 10 sec | Investigate regional distribution |

Dashboards show version timeline: publish time, regional arrival, SDK adoption curve, rollback events.

---

## 13. Rollout safety and operations

1. **Staged config rollout:** new snapshot first to internal/canary SDK cohort, then 1%, 10%, 100% of SDK instances by instance hash, with automatic halt on error/default-rate regression. Note: this stages config delivery; user-facing percentage rollout is separate flag logic.
2. **Automatic rollback:** republishes previous content as a new higher version. Never decrement version.
3. **Kill switch drill:** game-days for region failure, bad publish, stream gateway loss, CDN failure.
4. **Capacity:** gateway fleets autoscale on connections and fan-out; load test at 3× expected SDK connections and 1M evals/sec aggregate in SDK benchmark.
5. **Backpressure:** telemetry pipeline sampled and async; evaluation path never waits on metrics.
6. **Runbooks:** stale SDKs, propagation lag, bad flag, compromised SDK key, region evacuation.

Deployment: Kubernetes per region, Terraform-managed, GitOps delivery, PodDisruptionBudgets, multi-AZ nodes, health-based DNS/traffic shifting. This matches a standard AWS/Azure/GCP platform setup: EKS/AKS/GKE, Helm, ArgoCD, Prometheus/Grafana, OpenTelemetry tracing for control/distribution planes.

---

## 14. Alternatives considered

### Central evaluation API

Rejected. Adds network RTT and tail latency to every evaluation, creates hot partition and regional dependency, costs more, and still needs caching to hit sub-10ms globally. Local evaluation is simpler and faster.

### Polling only

Rejected as primary mechanism. To guarantee <2 sec propagation, polling interval must be <2 sec for every SDK, creating thundering herds and waste. Polling remains fallback.

### CDN-only snapshots

Good fallback, insufficient alone: CDN invalidation and client poll timing make p99 <2 sec hard to guarantee. Use CDN for immutable snapshots, streaming for deltas.

### Database replication to every app

Rejected. Couples app fleet to DB topology, schema, and failure modes. Signed snapshots are portable across clouds and languages.

### Edge workers evaluation

Useful for browser/edge use cases and can complement SDKs, but server-side local SDK is lower latency and avoids per-evaluation edge cost. Same snapshot format can power edge evaluation where needed.

---

## 15. Trade-offs and risks

- **Eventual consistency window:** up to 2 seconds where SDKs disagree. Mitigated by monotonic versions, deterministic bucketing, and documenting flags as rollout controls, not security controls.
- **Snapshot size growth:** too many flags/rules bloat SDK memory and startup. Mitigated by flag lifecycle/archival, project/environment scoping, compression, delta updates, payload budgets in CI.
- **Client-side exposure:** browser/mobile snapshots are visible to users. Mitigated by client-visible flag filtering and never putting secrets or sensitive segments in client snapshots.
- **Bad targeting logic:** a wrong rule can enable a feature for everyone. Mitigated by validation, preview/test contexts, approvals, staged delivery, kill switch, auto-rollback.
- **Stream connection scale:** many idle connections need careful gateway tuning, heartbeat, load-balancer timeouts. Mitigated by regional fleets, connection draining, jittered reconnect, polling fallback.
- **Clock skew:** do not rely on wall-clock for ordering; use monotonic versions. Timestamps only for observability and scheduled rollouts with server-side publish.

---

## 16. Testing strategy

- SDK unit tests: bucketing stability, rule matching, semver, prerequisites, kill switch, default behaviour.
- Property tests: rollout monotonicity, percentage distribution within tolerance, no version regression.
- Contract tests: snapshot schema compatibility across SDK versions; old SDK ignores unknown fields safely.
- Load tests: 1M evals/sec aggregate benchmark; gateway fan-out to 100k simulated SDKs; publish storm.
- Chaos tests: kill region, kill gateways, delay change log, corrupt delta, expired signature, CDN outage; assert evaluations continue on last known good.
- Propagation test: synthetic SDKs in each region measure publish-to-apply latency continuously; SLO burn alerts.
- Security tests: tampered snapshot rejected, revoked SDK key rejected, client snapshot contains no server-only flags.

---

## 17. Implementation plan

**Phase 1 — MVP:** control plane CRUD + audit, snapshot publisher, object storage/CDN, polling SDK for one language, local evaluation, metrics.  
**Phase 2 — Streaming:** regional gateways, delta protocol, heartbeat/adoption, kill switch, staged config rollout, auto-rollback.  
**Phase 3 — Scale/hardening:** multi-region active distribution, SDKs for major languages, browser/mobile scoped snapshots, approvals, Terraform provider, experimentation/exposure analytics.  
**Phase 4 — Advanced:** scheduled rollouts, segment sync, edge evaluation, anomaly detection on variation metrics.

---

## 18. Conclusion

The winning design is boring in the right places: local evaluation, immutable versioned snapshots, signed deltas, push distribution with polling/CDN fallback, and fail-static SDKs. It meets 1M evaluations/sec and sub-10ms latency by removing the network from evaluation, meets sub-2-second propagation with streaming fan-out, and survives regional failure because no region is on the evaluation path.

The main engineering discipline is operational: validation, staged rollout, observability of propagation/adoption, kill switches, and rollback. Feature flags are a production change mechanism; treat every publish like a deployment.
