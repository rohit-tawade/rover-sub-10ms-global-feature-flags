# Sub-10ms Global Feature Flags

**Challenge 3 — Rover design challenge**
Author: Rohit Tawade (DevOps / SRE / Cloud Engineer)

Serve **1M feature-flag evaluations per second worldwide**, with flag updates
propagating globally in **under 2 seconds**, and **zero evaluation outage if
an entire cloud region fails**.

---

## TL;DR

The core decision: **never evaluate a flag over the network.**

Evaluation happens **in-process**, inside an SDK embedded in the application,
against a local in-memory copy of the flag configuration. A local hash lookup
takes microseconds, so the 10ms budget is met with orders of magnitude to
spare, and evaluation keeps working even if every backend we own is down.

That turns a hard problem (1M rps global API at p99 < 10ms) into an easier
one: **distributing small, versioned configuration updates to many SDK
instances quickly and reliably.** Config changes are rare (humans toggling
flags), tiny (kilobytes), and can be pushed over long-lived streaming
connections through regional relay tiers.

```mermaid
flowchart LR
    subgraph CP["Control plane (one primary region)"]
        UI[Admin UI / API] --> DB[(Postgres<br/>flags + audit log)]
        DB --> PUB[Change publisher<br/>outbox pattern]
    end
    PUB --> BUS{{Global pub/sub<br/>per-environment topics}}
    BUS --> R1[Relay tier<br/>us-east]
    BUS --> R2[Relay tier<br/>eu-west]
    BUS --> R3[Relay tier<br/>ap-south]
    BUS --> R4[Relay tier<br/>ap-southeast]
    BUS --> R5[Relay tier<br/>sa-east]
    R1 -. SSE/gRPC stream .-> SDK1[SDK in app<br/>local cache + eval]
    R2 -. SSE/gRPC stream .-> SDK2[SDK in app<br/>local cache + eval]
    R3 -. SSE/gRPC stream .-> SDK3[SDK in app<br/>local cache + eval]
    SDK1 --> APP1[Application code<br/>flag evaluation: local, ~µs]
```

---

## 1. Requirements and assumptions

### Given

| Requirement | Target |
|---|---|
| Evaluation throughput | 1M evaluations/sec, worldwide |
| Evaluation latency | p99 < 10ms ("sub-10ms") |
| Update propagation | < 2s, worldwide |
| Availability | Zero regional outage if a cloud region fails |

### Assumptions I am making (and would confirm with the team)

1. **Evaluations are reads, updates are rare.** Flags are toggled by humans
   or deploy pipelines — say ≤ 10 updates/minute at peak across all
   projects, versus 1M evaluations/sec. This read/write asymmetry is what
   the whole design exploits.
2. **Scale of configuration:** up to ~5,000 flags per environment, a handful
   of environments (prod/staging/dev) per project, ~200 projects. One
   environment's full config is a few MB of JSON (math in §3).
3. **SDK instances:** ~100,000 application instances worldwide embedding the
   SDK (servers, plus optionally mobile/web clients with a restricted key).
   At 1M eval/sec that is only ~10 eval/sec per instance on average; hot
   services will do far more, which is fine because evaluation is local CPU.
4. **Targeting context stays local.** Evaluation needs user attributes
   (user ID, plan, country). Evaluating locally means those attributes never
   leave the customer's process — good for privacy and latency.
5. **Eventual consistency is acceptable for ≤ 2s.** During propagation,
   different instances may briefly see different flag values. This is
   inherent to any <2s global system (speed of light alone: ~150–300ms
   intercontinental RTT) and is standard for feature flags. What we *do*
   guarantee is monotonicity: an instance never goes backwards to an older
   version (see §5).
6. **A stale flag is better than a crashed app.** If we cannot reach the
   control plane, SDKs keep serving the last known config indefinitely
   (fail-static), rather than erroring.

### Non-goals

- Experimentation/statistics platform (assignment logging hooks are provided,
  analysis is out of scope).
- Per-evaluation billing-grade metering (we aggregate counters instead, §9).

---

## 2. Why not a remote evaluation API?

Worth stating explicitly, because it is the obvious first design:

- 1M rps of remote calls means every application request pays a network hop:
  even same-region, p99 network + TLS + LB + service time makes a 10ms
  budget fragile, and cross-region calls blow it entirely.
- Egress: ~300 bytes/evaluation (request context + response) × 1M/sec
  ≈ 300 MB/s ≈ 2.4 Gbps sustained, ~780 TB/month of egress. Egress cost
  alone would dwarf everything else in this design.
- Availability coupling: if the flag service is down, every customer's app
  either blocks or needs fallback logic anyway — at which point you have
  built the local cache, so you may as well evaluate from it.

Local evaluation removes all three problems at once. This is also how mature
flag platforms (LaunchDarkly, Split, Flagsmith self-hosted relay) work.

---

## 3. Capacity math

**Evaluation (local):**
- In-memory map lookup + rule evaluation + MurmurHash3 bucketing:
  ~1–10 µs per evaluation on one core. A single instance can do
  >100k eval/sec/core, so 1M/sec globally is trivially spread across the
  fleet. p99 evaluation latency is dominated by the host app, not us.

**Configuration size:**
- Average flag: key, variations, targeting rules, rollout % ≈ 500 bytes JSON.
- 5,000 flags ≈ 2.5 MB raw, ~300–500 KB gzipped. A full snapshot download
  is cheap; we only need it on SDK start or after a version gap.
- A single-flag delta update: ~0.5–2 KB.

**Update fan-out:**
- 100,000 SDK instances × 2 KB delta = 200 MB total egress per update,
  split across 5 regions ≈ 40 MB per region per update. At 10 updates/min
  peak that is ~7 MB/s per region — negligible for a small relay fleet.
- Connections are the real resource: 100k long-lived streams ÷ 5 regions
  = 20k connections/region. A single Go relay node comfortably holds
  50k+ idle SSE/gRPC connections (mostly idle, small buffers), so 3 nodes
  per region gives N+1 redundancy with huge headroom.

**Propagation latency budget (target < 2s, p95):**

| Stage | Budget |
|---|---|
| Write commit in Postgres | ~50 ms |
| Outbox publisher → global pub/sub | ~50 ms |
| Cross-region pub/sub delivery | 300–800 ms |
| Relay → SDK push (existing connection) | ~50 ms |
| SDK applies delta, swaps cache pointer | < 5 ms |
| **Total typical** | **~0.5–1.0 s** |

The dominant term is physics (intercontinental links), not compute. 2s is
achievable with streaming push; it would *not* be achievable with client
polling at any sane interval (polling every 1s from 100k instances =
100k rps of mostly-empty responses, and still ~1s average staleness).

---

## 4. Architecture

### 4.1 SDK (the data plane)

- Embedded library (Go/Java/Node/Python/…), initialised with an SDK key and
  environment.
- On start: downloads a **full versioned snapshot** of the environment's
  flags from the nearest relay (or CDN-cached snapshot as fallback), loads
  it into an immutable in-memory structure.
- Opens a **long-lived streaming connection** (SSE over HTTP/2, or gRPC)
  to the regional relay and applies **delta updates** as they arrive.
- Evaluation API is synchronous and local:
  `flags.bool("new-checkout", userContext, defaultValue)`.
- Cache swaps are atomic pointer swaps — evaluations never lock and never
  see a half-applied update.
- If the stream drops: exponential backoff + jitter reconnect; meanwhile
  keep evaluating from cache. If the SDK has *never* loaded a snapshot,
  return the caller-supplied default and log loudly.
- Percentage rollouts use **consistent bucketing**:
  `bucket = murmur3(flagKey + ":" + userId) % 100000`, so a user stays in
  the same bucket as rollout % grows, and every instance agrees without
  coordination.

### 4.2 Control plane

- Admin UI + API for creating/editing flags, targeting rules, rollouts,
  kill switches. Deployed in **one primary region** (writes are rare;
  a single writer per environment keeps versioning trivially correct, §5).
- **Postgres** stores flags, environments, projects, and an append-only
  **audit log** (who changed what, when, before/after). Every write
  increments a **monotonic version number per environment** in the same
  transaction.
- **Transactional outbox:** the same DB transaction writes an outbox row;
  a publisher process streams outbox rows to the global pub/sub. This
  guarantees we never commit a flag change without publishing it, and never
  publish an uncommitted change — no dual-write inconsistency.
- Snapshots are materialised to object storage (S3/GCS) per version, signed
  (§8), and served via CDN as a bootstrap/fallback path.

### 4.3 Distribution: pub/sub + regional relays

- A **global pub/sub** layer carries delta events (e.g. Kafka with
  cross-region replication, or a managed equivalent; the exact product
  matters less than: per-environment ordering, at-least-once delivery,
  replay from a version offset).
- **Relay tier per region** (stateless Go service on Kubernetes): subscribes
  to pub/sub, maintains the current snapshot per environment in memory, and
  fans deltas out to connected SDKs. Relays are the shock absorber between
  "one event on the bus" and "20k SDK connections in this region."
- SDKs find their relay via **anycast / GeoDNS** (`stream.flags.example.com`
  resolves to the nearest healthy region). If a region dies, DNS/anycast
  shifts new connections to the next region automatically.
- **Kill-switch priority lane:** emergency flag flips are published on a
  separate high-priority topic that relays process ahead of normal deltas,
  targeting < 500ms propagation. (In practice all deltas are fast; the lane
  protects us during a burst of bulk changes.)

### 4.4 Deployment shape (my home turf)

- Kubernetes (EKS/GKE/AKS — design is cloud-agnostic) per region, Terraform
  for the regional stacks, ArgoCD/GitOps for deploys, Prometheus + Grafana
  for observability (§9). Relays are stateless and horizontally scalable on
  connection count, not CPU.

---

## 5. Consistency model

- **Single writer per environment** (the control plane primary region)
  assigns each change a strictly increasing version: v1041, v1042, …
- Deltas carry `(environment, version, changes[])`. SDKs apply a delta only
  if `version == current + 1`. If there is a **gap** (missed event,
  reconnect), the SDK requests a fresh snapshot instead of guessing —
  self-healing, no partial state.
- SDKs **ignore versions ≤ current**, so duplicate or out-of-order delivery
  (at-least-once pub/sub) is harmless. An instance's view only moves forward.
- Result: **eventual consistency with monotonic reads per instance**, and a
  bounded staleness of ~2s in normal operation. Two instances may disagree
  for up to ~2s after a change; no instance ever flaps backwards.
- If the primary region is lost: evaluations are unaffected (SDKs serve
  from cache; relays in other regions keep streaming the last known state).
  *Writes* pause until we promote a standby control plane in another region
  (Postgres replica + publisher failover, target < 5 min, rehearsed). I
  accept paused writes during a regional disaster in exchange for never
  having split-brain flag versions — flag *changes* during an outage are
  exactly when you least want ambiguity. (A kill switch flipped just before
  the region died has already propagated; one flipped during the outage
  waits for failover. This is the main tradeoff of the design, see §11.)

---

## 6. Failure modes

| Failure | Behaviour | User impact |
|---|---|---|
| One relay node dies | SDKs reconnect to another node (LB), cache serves meanwhile | None |
| Entire region dies | Anycast/GeoDNS moves SDK streams to next region; SDKs evaluate from local cache during reconnect | None for evaluation; updates may take the long path |
| Pub/sub partition | Relays serve last known snapshot; SDKs keep evaluating; on heal, version-gap detection triggers snapshot resync | Flags stale, apps fine |
| Control plane down | No new flag changes; evaluation unaffected | None for evaluation |
| Bad flag config pushed | Schema validation at write time; staged rollout of the *config itself* to canary SDKs first; one-click rollback = publish previous version as a new version | Contained, reversible in seconds |
| SDK bug / poison delta | SDK validates schema + signature before applying; invalid delta ignored, previous cache kept, alert fired | None |
| Thundering herd after outage | Reconnect backoff + jitter; snapshots served from CDN, not origin; relays shed load by serving snapshot-only mode | Gradual recovery |
| Clock skew | Ordering uses version numbers, never wall-clock timestamps | None |

The design principle: **evaluation availability is decoupled from everything
else.** The only way evaluation fails is if the host application itself is
down — which is precisely "zero regional outage" for the flag system.

---

## 7. Rollout and rollback

Two different things, both supported:

1. **Flag rollouts (product):** percentage rollouts with consistent
   bucketing, targeting rules (plan, country, user segment), scheduled
   changes, and prerequisite flags. Ramp 1% → 10% → 50% → 100% with
   automatic halt if error-rate guardrails (fed from §9 metrics) trip.
2. **Config safety (platform):** every change is versioned and auditable;
   rollback is republishing the previous snapshot as a new version, which
   propagates through the same <2s path. Dangerous changes can be staged:
   publish to internal/canary environments first, then prod.

---

## 8. Security

- **SDK keys are scoped:** server-side keys (full flag set for one
  environment) vs client-side keys (only flags explicitly marked
  client-visible — never leak internal targeting rules to browsers/mobile).
- **Signed snapshots and deltas** (Ed25519): SDKs verify signatures before
  applying, so a compromised CDN or MITM cannot inject flag values.
- TLS everywhere; relay connections authenticated by SDK key, rate-limited
  per key.
- **RBAC + approval workflow** in the control plane (e.g. prod changes need
  a second approver), full audit log, SSO for admins.
- **Privacy:** user attributes are evaluated locally and never transmitted;
  the only telemetry leaving the SDK is aggregated counters (§9), with no
  user IDs.

---

## 9. Observability and SLOs

Per-evaluation logging at 1M/sec would be its own big-data problem, so SDKs
emit **aggregated counters** every 30s (evaluations per flag per variation,
evaluation latency histogram, current config version, stream state) —
sampled further for very hot flags. Pipeline: SDK → regional collector →
Prometheus/OTel → Grafana; alerting on the SLOs below.

| SLO | Target |
|---|---|
| Evaluation latency (SDK-local) | p99 < 10ms (expect < 1ms) |
| Evaluation availability | 99.99% (bounded by host app) |
| Update propagation (write → 99% of SDKs) | p95 < 2s |
| Config freshness (SDKs on latest version) | > 99% within 5s of a change |
| Control plane write availability | 99.9% (writes may pause in regional disaster) |

Key dashboards/alerts: propagation lag per region, % SDKs on stale version,
relay connection count and reconnect rate, snapshot resync rate (a spike
means we're dropping deltas), kill-switch propagation time.

---

## 10. Rough cost estimate

At the stated scale (100k SDK instances, 5 regions):

| Component | Estimate/month |
|---|---|
| Relay fleet: 5 regions × 3 nodes (small VMs / k8s nodes) | ~$1,500 |
| Control plane (API + Postgres + publisher, primary + standby) | ~$800 |
| Pub/sub (managed Kafka or equivalent, low throughput) | ~$600 |
| Object storage + CDN snapshot serving | ~$200 |
| Telemetry pipeline + metrics storage | ~$700 |
| **Total** | **~$3,800/month** |

The point of the estimate: because evaluation is local and updates are tiny,
cost scales with **number of SDK instances and regions**, not with the
1M evaluations/sec. A remote-evaluation design would spend more than this
total on egress alone (§2).

---

## 11. Tradeoffs and alternatives considered

1. **Single-writer control plane vs multi-region active-active writes.**
   Chose single-writer: trivially correct monotonic versioning, no conflict
   resolution. Cost: writes pause during a primary-region disaster (failover
   < 5 min). Active-active would need CRDTs or last-writer-wins with vector
   clocks and risks divergent flag states — a bad failure mode for a kill
   switch. Revisit only if write availability becomes a hard requirement.
2. **Streaming push (SSE/gRPC) vs polling.** Push wins on propagation
   latency and total request volume; costs us long-lived connection
   management (heartbeats, reconnect storms — mitigated in §6). Polling is
   kept only as a degraded fallback for restricted networks.
3. **Full snapshot in every SDK vs per-flag fetch.** Snapshot is a few
   hundred KB compressed and makes evaluation purely local; per-flag fetch
   reintroduces network latency and cache-miss storms. Snapshot wins at
   this config size; if flags per environment grew to ~100k, I'd shard
   snapshots by flag namespace.
4. **Build vs buy.** In a real job I'd first evaluate LaunchDarkly/Split/
   Flagsmith: this design deliberately mirrors their proven architecture.
   Building is justified by cost at scale, data-residency, or embedding
   requirements — not by novelty.

---

## 12. What I would build first

**Week 1 (MVP that proves the core):**
- Postgres schema (projects, environments, flags, versions, audit, outbox)
  + control-plane API with validation and RBAC stub.
- Snapshot generation + signing; delta publisher from the outbox.
- One relay service (Go) with SSE streaming, in-memory snapshot, fan-out.
- One SDK (Go or Node) with local evaluation, consistent bucketing,
  version-gap resync, fail-static behaviour.
- Load test: simulate 100k SDK connections and a flag flip; measure
  propagation p95 and evaluation p99. Dashboards for the §9 SLOs.

**Next:** multi-region relays + anycast, kill-switch lane, canary config
rollout, client-side keys, more SDK languages, guardrail auto-halt.

**Later (only if scale demands):** active-active writes, snapshot sharding,
per-evaluation event streaming for experimentation, edge-worker evaluation
for browser clients.

---

## 13. Testing strategy (brief)

- **Unit/property tests** for bucketing (stability, distribution) and delta
  application (gap/duplicate/out-of-order handling).
- **Chaos drills:** kill a relay region during load test; partition pub/sub;
  verify zero evaluation errors and bounded staleness. Game-day the control
  plane failover quarterly.
- **Load tests** at 2× stated scale for connections and fan-out before
  launch; propagation latency measured end-to-end with synthetic SDKs in
  each region continuously (canary probes), not just in tests.

---

## 14. AI-use note

Transparently, as requested: I used an AI assistant (ChatGPT) to help draft
and structure this document and to sanity-check the capacity math, the same
way I use Copilot/Gemini/Claude in my daily DevOps work. The architecture
choices, tradeoffs, and numbers are ones I can explain and defend in the
walkthrough, and I have not built this exact system in production — my
background is operating Kubernetes/cloud platforms (AWS/Azure/GCP,
Terraform, Prometheus/Grafana), which is where the deployment and
observability sections come from. Happy to walk through my AI history and
any section in depth.
