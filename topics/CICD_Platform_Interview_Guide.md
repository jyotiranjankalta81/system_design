# CI/CD Platform (Build Orchestration & Deployment) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **CI/CD Platform** (like GitHub Actions, GitLab CI, or Buildkite) end-to-end—covering **DAG Orchestration & Concurrency Groups**, **Ephemeral MicroVM Runners & Content-Addressable Caching**, **Zero-Trust OIDC Secrets & Log Masking**, **Progressive Delivery (Canary / Blue-Green / Rolling) with Automated Rollbacks**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Git webhook triggers, YAML DAG pipelines, matrix builds, ephemeral isolated runners, artifact/layer caching, secrets injection & log masking, multi-env deployments with rollback. **NFR:** `< 5 s` trigger-to-queue latency, `< 2 s` log streaming p95, `99.95%` control-plane availability, strong tenant isolation. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `50K` builds/day (`~0.6` avg, `~5–10` peak builds/sec), `~250K` jobs/day, `~5,000` peak concurrent runners, `~5 TB/day` artifacts + `~50 TB` hot build cache, `~125 MB/s` peak log ingestion. |
| **09–13 min** | **3. Pipeline Schema, APIs & State Machine** | Declarative `.ci/pipeline.yml` schema, Webhook/Run/Approval REST APIs, idempotent webhook dedup (`delivery_id`), and Job State Machine (`QUEUED -> LEASED -> RUNNING -> SUCCEEDED/FAILED/CANCELLED`). |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw Control Plane vs. Execution Plane: `Git Webhook Gateway -> Parser & DAG Orchestrator -> Distributed Job Queue -> Ephemeral Runner Fleet (Firecracker/K8s) -> Artifact/Cache Store + Secrets Vault + Log Streamer + Deployment Controller`. |
| **17–24 min** | **5. Deep Dive #1: DAG Orchestration & Scheduling** | Cycle detection & topological scheduling, matrix fan-out, **concurrency groups (`cancel-in-progress`)**, conditional expressions (`if: success() && branch == 'main'`), idempotent compare-and-swap state transitions & lease heartbeats. |
| **24–31 min** | **6. Deep Dive #2: Ephemeral Runners, Caching & Security** | **Warm microVM pool** (`< 1 s` claim vs `15–30 s` cold boot), Firecracker vs DinD isolation, **content-addressable cache** + Docker BuildKit layer cache, **OIDC short-lived tokens** (no static cloud keys!), and **Aho-Corasick streaming secret masking**. |
| **31–36 min** | **7. Deep Dive #3: Deployment Strategies & Rollback** | **Rolling**, **Blue-Green**, and **Canary** progressive traffic shifts, automated Prometheus/OTel metric rollback gates, environment protection rules (manual approvals + exclusive deploy locks). |
| **36–42 min** | **8. LLD (Low-Level Design)** | `PipelineDAG` (Kahn's topo sort + cycle check), `ConcurrencyManager`, `RunnerPool` (label/resource bin-packing), `ArtifactCache` (CAS + restore-keys), `SecretMasker`, and `DeploymentStrategy` (Strategy Pattern). |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Zombie runner recovery via leases, webhook replay storms, cache poisoning across PR forks, flaky test quarantine, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Event-Driven Pipeline Triggers:** Ingest Git webhooks (`push`, `pull_request`, `tag`), cron schedules, and manual dispatches; parse declarative YAML into a **Directed Acyclic Graph (DAG)** of jobs with dependencies (`needs`), conditionals, and matrix expansions.
2. **Distributed Build Execution:** Dispatch runnable jobs to **ephemeral, isolated runners** matched by OS, arch, labels (`gpu`, `arm64`), and CPU/RAM specs, streaming stdout/stderr logs in near real time.
3. **Artifacts & Build Caching:** Persist job outputs (binaries, test reports) for downstream jobs/releases, and accelerate builds with **dependency caches** and **Docker/OCI layer caches**.
4. **Secrets & Supply-Chain Security:** Store encrypted tenant secrets, mint **short-lived OIDC tokens** for cloud deployments, and **redact secrets** from all logs automatically.
5. **Continuous Deployment (CD) & Rollbacks:** Support **Rolling**, **Blue-Green**, and **Canary** rollouts across environments (`staging -> prod`) with **manual approval gates**, **environment deploy locks**, and **automated metric-driven rollbacks**.

### Non-Functional Requirements (NFR)
1. **Low Dispatch Latency:** Webhook ingestion to first queued job in **< 5 s**; warm runner acquisition in **< 2 s**; live log tail latency **< 2 s p95**.
2. **Strong Multi-Tenant Isolation:** Untrusted PR code from public forks must **never** escape the sandbox, inspect host metadata (`169.254.169.254`), pivot across tenants, or read production secrets.
3. **High Control-Plane Availability (`99.95%+`):** Orchestrator crashes or runner preemptions must **never** lose workflow state or double-execute non-idempotent deployment steps.
4. **Elasticity & Cost Efficiency:** Scale runner fleet cleanly for weekday daytime bursts (3–5x average) while reclaiming idle VMs within minutes.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a multi-tenant CI/CD platform handling ~50K builds/day—covering webhook ingestion, DAG orchestration with concurrency cancellation, ephemeral Firecracker runners with content-addressable caching, OIDC/secret masking, and progressive deployments with automated rollback. Should we prioritize cloud-hosted multi-tenant runners or self-hosted runner agents?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Build & Job Throughput
- **Daily Builds:** **50,000 pipeline runs/day**.
- **Jobs per Pipeline:** Average **5 jobs/build** (lint, unit test, integration, docker build, deploy) $\rightarrow$ **250,000 jobs/day**.
- **Average Build Rate:** $50{,}000 / 86{,}400 \approx \mathbf{0.58\text{ builds/s}}$ ($\sim 2.9\text{ jobs/s}$).
- **Peak Burst (Workday CI Rush, 10x avg):** **~6 builds/s** ($\sim \mathbf{30\text{ jobs/s}}$).

### Concurrent Runner Pool Sizing (Little's Law)
- Assume average job duration $W = \mathbf{120\text{ s}}$ (2 minutes).
- Average concurrent runners: $L_{\text{avg}} = 2.9 \times 120 \approx \mathbf{350\text{ runners}}$.
- Peak concurrent runners (with 10x burst, or `~40 jobs/s`): $L_{\text{peak}} = 40 \times 120 = \mathbf{4{,}800\text{ concurrent runners}}$ (~**5,000 microVMs**).
- If each runner averages `4 vCPU / 8 GB RAM`, peak compute footprint is **20,000 vCPUs** across auto-scaling Spot/On-Demand host nodes.

### Storage & Log Streaming Bandwidth
- **Build Logs:** Avg `500 KB/job` $\times 250{,}000\text{ jobs/day} = \mathbf{125\text{ GB/day}}$ ($\sim 3.75\text{ TB/month}$ compressed $\rightarrow$ ~`750 GB/month` at 5:1 gzip).
  - Peak log ingestion: $5{,}000\text{ concurrent runners} \times 25\text{ KB/s} = \mathbf{125\text{ MB/s}}$.
- **Artifacts & Caches:**
  - Avg `100 MB` artifacts/build $\times 50{,}000 = \mathbf{5\text{ TB/day}}$ (30-day retention $\rightarrow$ **~150 TB** in S3/GCS).
  - Content-addressable dependency/Docker layer cache (deduplicated across commits): **~50–100 TB** hot tier with 7–14 day LRU eviction.

---

## 3. Pipeline Schema, APIs & State Machine (09–13 min)

### Declarative Pipeline YAML Schema
```yaml
name: payments-service-ci
on:
  push: { branches: ["main"] }
  pull_request: { branches: ["main"] }

concurrency:
  group: "${{ github.ref }}-${{ github.workflow }}"
  cancel-in-progress: true          # Cancel stale PR commits immediately!

jobs:
  lint:
    runs-on: ["ubuntu-24.04", "small"]
    steps: ["ruff check .", "mypy src/"]

  test:
    needs: ["lint"]
    strategy:
      matrix: { python: ["3.11", "3.12"], shard: [1, 2] }
    runs-on: ["ubuntu-24.04", "medium"]
    cache: { key: "pip-${{ matrix.python }}-${{ hashFiles('poetry.lock') }}", restore-keys: ["pip-${{ matrix.python }}-"] }

  deploy-prod:
    needs: ["test"]
    if: "github.ref == 'refs/heads/main'"
    environment: { name: "production", requires-approval: true }
    strategy: { type: "canary", steps: [10, 50, 100], error_rate_max: 0.01 }
```

### Core Control-Plane APIs
- `POST /v1/webhooks/git` — Validates HMAC-SHA256 signature (`X-Hub-Signature-256`), deduplicates by `X-GitHub-Delivery` UUID, enqueues parse event.
- `POST /v1/pipelines/{run_id}/cancel` — Marks run & active jobs `CANCELLING`; runners receive abort via heartbeat response.
- `POST /v1/runners/lease` — Long-poll by runner agent specifying `{labels, cpu, mem}`; returns signed job lease + short-lived job JWT.
- `POST /v1/jobs/{job_id}/heartbeat` — Extends lease (`30 s` TTL) and returns `should_cancel` flag.
- `POST /v1/environments/{env}/approvals/{run_id}` — RBAC-verified human approval transitioning `WAITING_APPROVAL -> QUEUED`.

### Job State Machine (Idempotent CAS Transitions)
```text
PENDING ──(deps met)──> QUEUED ──(runner lease)──> RUNNING ──> SUCCEEDED
   │                      │                          │
   └──(dep failed/cancel)─┴──(concurrency cancel)────┴──> CANCELLED / FAILED
```
Every transition uses `UPDATE jobs SET state = :new, version = version + 1 WHERE job_id = :id AND state = :expected AND version = :ver` so duplicate workers/events never corrupt state.

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Git["Git Provider\n(GitHub / GitLab)"] -->|"Signed Webhook\n(HMAC + Delivery ID)"| WH["Webhook Gateway\n(Verify + Dedup)"]
    WH -->|"Trigger Event"| Parser["Pipeline Parser &\nDAG Orchestrator"]
    Parser <-->|"CAS State & History"| MetaDB[("Control Plane DB\nPostgres (Sharded by Repo)")]

    Parser -->|"Runnable Jobs\n(Priority + Labels)"| Queue["Distributed Job Queue\n(Kafka / Redis Streams)"]
    Queue -->|"Lease Match"| WarmPool["Runner Pool Manager\n(Warm Firecracker MicroVMs)"]

    subgraph ExecutionPlane ["Execution Plane (Isolated Ephemeral Sandboxes)"]
        WarmPool --> Runner["Ephemeral Runner\n(Read-Only Base + Ephemeral NVMe)"]
    end

    Runner <-->|"Upload/Restore CAS Chunks\n(Pre-signed URLs)"| Cache["Artifact & Layer Cache\n(S3/GCS + Regional NVMe Cache)"]
    Runner -->|"OIDC JWT Exchange\n& Encrypted Secrets"| Vault["Secrets Vault & OIDC STS"]
    Runner -->|"Buffered Batches\n(Secret-Masked)"| LogIngest["Log Streamer\n(Kafka -> S3 + WebSocket/SSE)"]

    Parser -->|"Deploy Step"| DeployCtrl["Deployment Controller\n(Canary / Blue-Green / Rolling)"]
    DeployCtrl <-->|"PromQL Error/Latency Gates"| Metrics["Observability\n(Prometheus / OTel)"]
    DeployCtrl -->|"Traffic Shift / Rollback"| K8s["Target Clusters\n(K8s / ECS / Edge LB)"]
```

### End-to-End Execution Flow
1. **Ingestion:** `Webhook Gateway` verifies HMAC signature, checks `delivery_id` in Redis/DB for idempotency, fetches `.ci/pipeline.yml` at exact commit SHA (never mutable branch head!), and persists the `PipelineRun`.
2. **DAG Expansion & Concurrency Check:** `DAG Orchestrator` validates acyclicity, expands `matrix` jobs, evaluates `concurrency.group` (cancelling older in-flight runs if `cancel-in-progress: true`), and pushes root jobs (zero `needs`) into `Distributed Job Queue`.
3. **Runner Lease & Secret Minting:** `Runner Pool Manager` claims a pre-warmed **Firecracker microVM** matching `runs-on` labels, injects ephemeral **job-scoped secrets** + an **OIDC JWT**, and sends the job payload.
4. **Execution, Caching & Streaming:** Runner restores cache via `hashFiles()` key, executes steps, masks any secret values in stdout/stderr before buffering chunks to `Log Streamer`, uploads artifacts directly to `S3/GCS` via pre-signed URLs, and reports completion.
5. **DAG Advancement & Deployment:** Orchestrator atomically marks job `SUCCEEDED`, unlocks downstream `needs` jobs, or invokes `Deployment Controller` for progressive rollout with automated metric rollback.

---

## 5. Deep Dive #1: DAG Orchestration & Scheduling (17–24 min)

### 5.1 Dependency Resolution, Cycle Detection & Matrix Fan-Out
- Parse YAML into a **job graph** $G = (V, E)$ where edge $u \rightarrow v$ means job $v$ declares `needs: [u]`.
- **Cycle Detection (Compile-Time Validation):** Run **Kahn's Algorithm** (`in_degree == 0` queue) or 3-color DFS at pipeline parse time. If visited nodes $< |V|$, immediately fail the pipeline with `INVALID_DAG_CYCLE` before allocating any runner.
- **Matrix Expansion:** Expand `matrix: {python: [3.11, 3.12], shard: [1, 2]}` into 4 concrete nodes (`test[3.11,1]`, ...), rewriting `needs: [test]` on downstream jobs to depend on **all 4 expanded nodes** (`fail-fast: true` cancels sibling matrix jobs on first failure).
- **Conditional Evaluation:** Evaluate `if:` expressions (`success()`, `failure()`, `always()`, branch filters) at edge traversal time. If a job's condition evaluates `false`, mark it `SKIPPED`—and note that downstream jobs with `needs: [skipped_job]` check whether `skipped_job` is considered satisfied or also skipped (`success()` skips if upstream failed, unless `always()`).

### 5.2 Concurrency Groups & Cancellation Races
- Developers push 5 commits in 3 minutes to a PR; running all 5 wastes 80% of compute.
- Use a **per-group ordered queue** keyed by `concurrency_group` (e.g., `pr-142-ci`):
  - **Only 1 active + 1 pending** run per group is ever needed!
  - If `cancel-in-progress: true`: atomically mark the currently `RUNNING` run `CANCELLING`, promote the newest run immediately, and propagate cancellation on the next runner heartbeat (`< 5 s`).
  - If `cancel-in-progress: false` (essential for **production deployments**!): keep at most 1 active deploy and 1 queued "latest" deploy, superseding intermediate queued deploys so deployments never run out-of-order or concurrently!

### 5.3 Idempotency, Zombie Runners & Split-Brain Prevention
- **Lease Tokens (Fencing):** When a runner claims a job, it receives a monotonic `attempt_id` + `lease_expires_at = now + 30s`.
- **Heartbeat & Reaper:** Runner renews lease every `10 s`. A background `LeaseReaper` scans `RUNNING` jobs where `lease_expires_at < now`. If a VM Spot-preempts or OOMs, the job is transitioned back to `QUEUED` (up to `max_retries` for infra failures—never auto-retry user script exit code `1`!).
- **Fencing Stale Results:** All status updates/artifact commits require `(job_id, attempt_id)`. If a partitioned old runner wakes up and posts `SUCCEEDED` with `attempt_id=1` after `attempt_id=2` was leased, the server rejects it (`409 Conflict`).

---

## 6. Deep Dive #2: Ephemeral Runners, Build Caching & Security (24–31 min)

### 6.1 Warm MicroVM Pool vs. Cold Start (Isolation + Speed)
| Runtime Option | Boot Latency | Isolation Boundary | Verdict for Multi-Tenant CI |
| :--- | :--- | :--- | :--- |
| **Shared Host Containers / DinD** | `~200 ms` | Shared Linux kernel | **Unsafe** for untrusted PRs (kernel CVEs, Docker socket escapes). |
| **Cloud VM Cold Boot (EC2/GCE)** | `25–60 s` | Hardware virtualization (KVM) | Too slow for `< 5 s` UX; destroys developer feedback loop. |
| **Firecracker MicroVM (Warm Snapshot Pool)** | **`125 ms–1.5 s`** | **Hardware KVM + dedicated guest kernel** | **Gold Standard** (used by AWS/Fly/Depot): restore pre-booted memory snapshot per job, destroy immediately after! |

- **Sizing the Warm Pool:** Maintain an adaptive buffer (`~10%` of current active fleet, e.g., `200–500` warm microVMs across popular `ubuntu-medium` profiles) using an EWMA predictor of recent arrival rates.
- **Zero-Persistence Hygiene:** Each microVM gets an ephemeral copy-on-write NVMe rootfs overlay that is **shredded/discarded** upon job exit—zero residual credentials or poisoned files can leak between tenants.

### 6.2 Content-Addressable Build Cache & Docker Layer Caching
1. **Content-Addressable Storage (CAS) for Dependencies:**
   - Key format: `<os>-<arch>-<prefix>-<sha256(lockfile)>` (e.g., `linux-x64-pip-9f86d0...`).
   - **Restore-Keys Prefix Fallback:** On exact miss, match longest prefix (`linux-x64-pip-`) to restore 90% of packages and install only the delta!
   - **Security Rule (Cache Poisoning Defense):** Caches are **scoped by branch/isolation boundary**. `pull_request` jobs from external forks can **read** `main`'s cache, **never write** to `main`'s cache (otherwise a malicious PR could poison a compiler binary cached for `main`!).
2. **Docker / OCI Layer Caching:**
   - Run **BuildKit** with `--cache-from=type=registry` / `--cache-to=type=s3,mode=max` backed by a **regional NVMe pull-through cache proxy** in the same AZ as the runner fleet so multi-GB layers transfer at `10+ Gbps` without hitting external rate limits.

### 6.3 OIDC Short-Lived Secrets & Streaming Log Masking
- **Eliminate Long-Lived Cloud Keys:** Instead of storing static `AWS_SECRET_ACCESS_KEY` in the CI DB, the runner requests a signed **OIDC JWT** from the platform (`iss: https://ci.example.com`, `sub: repo:org/app:ref:refs/heads/main:env:prod`, `exp: +5m`). AWS STS / GCP IAM verifies the OIDC signature + claims and issues **5-minute temporary credentials**—stolen PR forks cannot assume `prod` roles because `sub` doesn't match `refs/heads/main`!
- **Streaming Log Secret Masking:**
  - Before any log byte leaves the runner (and re-verified at `LogIngest`), pass chunks through an **Aho-Corasick multi-pattern matcher** loaded with all secret values **plus their common encodings** (`base64(secret)`, `url_encode(secret)`, JSON-escaped).
  - **Chunk-Boundary Edge Case:** A 32-char secret split across two stdout buffer flushes (`"secr"` + `"et123"`) would bypass naive per-line regex! Keep a **sliding overlap tail buffer** of `max_secret_len - 1` bytes in the runner log emitter before flushing lines downstream.

---

## 7. Deep Dive #3: Deployment Strategies & Automated Rollback (31–36 min)

### 7.1 Comparison of Deployment Strategies
| Strategy | Mechanism | Blast Radius | Resource Overhead | Rollback Speed |
| :--- | :--- | :--- | :--- | :--- |
| **Rolling** | Replace `maxUnavailable` / `maxSurge` pods batch-by-batch | Medium (mixed v1+v2 live) | Low (`+10–25%`) | Slow (re-deploy v1 pods) |
| **Blue-Green** | Spin up 100% Green fleet, smoke-test, flip LB pointer | Instant 100% on cutover | **2x compute** during swap | **Instant (< 1 s)** LB flip back to Blue |
| **Canary** | Route `5% -> 25% -> 50% -> 100%` to new version with bake gates | **Smallest (`5%`)** | Low (`+5–20%`) | **Instant (< 1 s)** drain canary weight to `0%` |

### 7.2 Automated Metric-Based Rollback Gates
```mermaid
sequenceDiagram
    autonumber
    participant DC as Deployment Controller
    participant LB as Ingress / Service Mesh
    participant Prom as Metrics (PromQL)

    DC->>LB: Shift Canary weight to 10% (v2)
    loop Every 30s during 5m Bake Window
        DC->>Prom: Query 5xx_rate(v2) & p99_latency(v2) vs baseline(v1)
        alt 5xx_rate > threshold OR p99 > 2x baseline
            DC->>LB: ABORT! Set v2 weight = 0% (100% v1)
            DC-->>DC: Mark Deployment ROLLED_BACK + page owner
        else Metrics healthy
            DC->>DC: Continue bake window
        end
    end
    DC->>LB: Promote next step (50% -> 100%)
```

### 7.3 Environment Protection & Exclusive Deploy Locks
- **Approval Gates:** `production` environment pauses at `WAITING_APPROVAL` until `N` authorized reviewers (excluding the PR author for SOX/SOC2 separation of duties!) sign off.
- **Exclusive Environment Mutex:** Only **one** deployment may mutate `production` at a time (`concurrency: group: deploy-prod, cancel-in-progress: false`). Acquire a fenced distributed lock (`env_lock_version`) passed down to the `Deployment Controller` so stale jobs can never overwrite a newer rollout.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class PipelineOrchestrator {
        -PipelineDAGBuilder dagBuilder
        -ConcurrencyManager concurrency
        -RunnerPool runnerPool
        -ArtifactCache cache
        -SecretMasker masker
        +submitPipeline(PipelineSpec, secrets) PipelineRun
        +tick() void
    }
    class PipelineDAG {
        -Map~String, JobNode~ nodes
        -Map~String, Set~String~~ dependents
        +validateAcyclic() List~String~
        +readyJobs(completed, running, cancelled) List~JobNode~
    }
    class ConcurrencyManager {
        -Map~String, String~ activeRunByGroup
        +acquire(group, runId, cancelInProgress) List~String~
        +release(group, runId) void
    }
    class RunnerPool {
        -List~RunnerSlot~ runners
        +registerRunner(RunnerSlot) void
        +acquire(requirements) Optional~RunnerSlot~
        +release(runnerId) void
    }
    class ArtifactCache {
        -Map~String, CacheEntry~ store
        +put(key, data, scope) String
        +get(key, restoreKeys, allowedScopes) Optional~CacheEntry~
    }
    class SecretMasker {
        -Set~String~ patterns
        +addSecret(value) void
        +mask(text) String
    }
    class DeploymentStrategy {
        <<interface>>
        +execute(currentVer, targetVer, healthProbe) DeploymentResult
    }

    PipelineOrchestrator --> PipelineDAG : builds & schedules
    PipelineOrchestrator --> ConcurrencyManager
    PipelineOrchestrator --> RunnerPool
    PipelineOrchestrator --> ArtifactCache
    PipelineOrchestrator --> SecretMasker
    DeploymentStrategy <|-- RollingDeployment
    DeploymentStrategy <|-- BlueGreenDeployment
    DeploymentStrategy <|-- CanaryDeployment
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Kahn's Topological Sort + Cycle Detection (`PipelineDAG`):** Validates acyclicity in $O(V + E)$ before a single VM is provisioned, and dynamically unlocks runnable jobs as upstream states become `SUCCEEDED` or `SKIPPED`.
2. **Concurrency Group Fencing (`ConcurrencyManager`):** Tracks active runs per group and returns run IDs to cancel cleanly when `cancel_in_progress=True`, preventing stale PR builds from wasting runners.
3. **Label & Resource Bin-Packing (`RunnerPool`):** Matches job `labels` (`ubuntu`, `gpu`) and `cpu`/`memory_mb` constraints against available warm runners, preferring exact/smallest-fit to avoid stranding large runners on tiny lint jobs.
4. **Content-Addressable Cache with Scope Isolation (`ArtifactCache`):** Keys entries by SHA-256 content digest + ordered `restore_keys` prefix fallback, enforcing read/write scope isolation between fork PRs and `main`.
5. **Strategy Pattern for Deployments (`DeploymentStrategy`):** Swaps `RollingDeployment`, `BlueGreenDeployment`, and `CanaryDeployment` behind a unified `execute()` contract with metric-threshold auto-rollback.

*(See runnable reference implementation in [cicd_platform_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/cicd_platform_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Golden Signals:** Queue wait time (`p50`/`p95` time from `QUEUED` to `RUNNING`), warm-pool hit rate (`> 90%`), cache hit rate, runner preemption rate, log drop rate, and deployment Mean Time to Rollback (MTTR).
- **Control-Plane Outage Survival:** Running microVMs hold pre-signed artifact/log upload tokens and buffer logs locally on NVMe if `LogIngest` blips; orchestrator reconstructs state cleanly from `Control Plane DB`.
- **Quota & Abuse Prevention:** Enforce per-org concurrent runner caps, max job timeout (`60 min` default), and require maintainer approval before running CI on first-time contributor fork PRs (prevents crypto-mining abuse!).

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why fetch `.ci/pipeline.yml` at the exact commit SHA rather than the branch head?**
   - Branches mutate continuously; fetching at `head_sha` guarantees every retry and downstream job sees the exact immutable workflow definition that triggered the run.
2. **How do you prevent a malicious PR from stealing production secrets or poisoning `main`'s cache?**
   - Restrict PRs from forks to a read-only token, withhold `prod` OIDC claims (`sub` includes branch + environment), run inside hardware-isolated Firecracker microVMs, and isolate cache writes to the PR's own scope.
3. **What happens if a runner crashes mid-job (e.g., AWS Spot preemption)?**
   - Its `30 s` lease expires; a background `LeaseReaper` re-queues the job with a new `attempt_id` (if infra-failure) and fences out any late packets from the dead attempt.
4. **How do you handle a secret that spans across two buffered log chunks?**
   - Keep a trailing overlap window of `max_secret_len - 1` bytes in the runner's log buffer before scanning with Aho-Corasick and flushing, plus mask base64/URL-encoded variants.
5. **Why use Firecracker microVMs instead of Docker-in-Docker (DinD) containers?**
   - DinD requires `--privileged` mode or exposing the host Docker socket, allowing trivial container escapes and noisy-neighbor kernel exploits; Firecracker gives full KVM guest-kernel isolation in `~125 ms`.
6. **How do you speed up `npm install` or Docker builds without slowing down ephemeral runners?**
   - Attach a pre-warmed regional NVMe read-through cache proxy and use content-addressable `hashFiles()` caching with `restore-keys` prefix fallback.
7. **How do you avoid thundering herds when 1,000 cron pipelines trigger at `00:00 UTC`?**
   - Add deterministic jitter (`hash(repo_id) % 300s`) on cron schedules and enforce per-tenant token-bucket admission into the job queue.
8. **How do you guarantee a deployment doesn't leave two versions fighting over `production`?**
   - Combine `concurrency: { group: deploy-prod, cancel-in-progress: false }` with an explicit fenced environment lock passed to the `DeploymentController`.
9. **When do you prefer Blue-Green over Canary?**
   - Blue-Green is ideal when running two versions simultaneously breaks stateful schemas/protocols (or for instant 100% cutover with 2x capacity); Canary is better for minimizing blast radius (`5%`) under continuous live traffic.
10. **What if the metrics provider (Prometheus) itself goes down during a Canary bake window?**
    - Fail safe! Never auto-promote a Canary blind—hold or auto-rollback if health probes return `UNKNOWN`/`TIMEOUT` past a grace window.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we split the CI/CD platform into a durable **Control Plane** and an isolated **Execution Plane**. Signed Git webhooks deduplicate by `delivery_id`, parse the commit-pinned YAML into an acyclic **DAG** with matrix expansion and **concurrency-group cancellation**, and dispatch jobs via fenced leases to a **warm Firecracker microVM pool**. Runners accelerate builds with **scoped content-addressable & layer caches**, authenticate to clouds via **short-lived OIDC tokens**, and stream logs through a **sliding-window secret masker**. Finally, deployments use **Rolling, Blue-Green, or Canary** strategies gated by exclusive environment locks and **automated metric-driven rollbacks**."*
