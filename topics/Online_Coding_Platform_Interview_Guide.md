# Online Coding Platform like LeetCode (Sandboxing & Job Queues) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for an **Online Coding & Judge Platform** (LeetCode / Codeforces / HackerRank) end-to-end—covering **Untrusted Code Sandboxing (namespaces, cgroups v2, seccomp-bpf, Firecracker/gVisor)**, **Priority Job Queues & Contest Burst Handling**, **Compile-Once Run-Many Verdict Engine**, **Real-Time Redis ZSET Leaderboards**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Problem catalog, interactive `Run Code`, full `Submit` against hidden testcases, multi-language support, real-time verdicts (`AC/WA/TLE/MLE/RE/CE`), timed contests + live leaderboard. **NFR:** Strict sandbox isolation, `< 2–5 s` p95 verdict latency, **100x contest burst resilience**, `99.95%` availability. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `500K` DAU (~`2.5M` submissions/day, `~30` avg QPS), **Weekly Contest Spike (`100K` submissions in 5 min $\approx 333\text{–}1{,}000$ peak QPS)**, judge worker pool sizing (`~1,000–2,000` workers), testcase SSD cache (`~50–100 GB`). |
| **09–13 min** | **3. APIs & Data Model** | `POST /submissions`, `GET /submissions/{id}`, `GET /submissions/{id}/stream` (SSE/WS), `GET /contests/{id}/leaderboard`. Submission & Verdict schema (`CE`, `AC`, `WA`, `TLE`, `MLE`, `RE`). |
| **13–17 min** | **4. High-Level Design (HLD)** | `Client -> API Gateway -> Submission Service (+ Postgres) -> Priority Job Queue (Run > Contest > Practice) -> Judge Worker Pool (Isolated Sandboxes + Local SSD Testcase Cache) -> Redis ZSET Leaderboard + SSE Status Push`. |
| **17–24 min** | **5. Deep Dive #1: Sandboxing & Security** | **Defense-in-Depth:** Linux **namespaces** (`pid`, `net`, `mnt`, `ipc`, `uts`, `user`), **cgroups v2** (`cpu.max`, `memory.max`, `pids.max`), **seccomp-bpf** syscall allowlist, read-only rootfs, network disabled, Firecracker/gVisor vs `nsjail`/bubblewrap trade-offs, fork-bomb & output-flood defense. |
| **24–31 min** | **6. Deep Dive #2: Job Queuing & Contest Bursts** | Multi-tier **Priority Queues** (`Run Code` interactive vs `Contest` vs `Practice`), **pre-warmed language runtime pools** (avoid JVM `800ms` cold start), **submission deduplication via code+problem hash**, adaptive backpressure (`Retry-After`, queue depth alerts). |
| **31–36 min** | **7. Deep Dive #3: Verdict Engine & Leaderboard** | **Compile-once, run-many** testcases, exact **CPU time vs wall-clock TLE**, **peak RSS MLE**, whitespace/float epsilon comparator, **Redis Sorted Set (`ZSET`)** composite scoring (`score * 1e9 - penalty_time`) with wrong-answer penalties. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `SubmissionQueue` (heap priority queue), `SandboxConfig` + `SandboxExecutor` (limits + syscall guard + output cap), `JudgeEngine` (hash cache + compile-once loop), `ContestLeaderboard` (tie-broken penalty scoring). |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Slow-judge poisoning, deterministic custom checkers, cheating/plagiarism detection, worker crash recovery, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Problem Catalog & Editorial:** Serve problem statements, constraints, sample testcases, and starter code templates across languages (C++, Python, Java, Go, JS/TS).
2. **Interactive `Run Code` & Full `Submit`:**
   - `Run Code`: Fast execution against 1–3 sample/custom inputs (priority interactive UX).
   - `Submit`: Compile once and execute against **50–200 hidden testcases**, returning exact verdict (`AC`, `WA`, `TLE`, `MLE`, `RE`, `CE`), runtime ms, peak memory KB, and failing testcase metadata (without leaking hidden testcase inputs!).
3. **Timed Contests & Live Leaderboard:** Run weekly 90-minute contests where accepted problems award points and wrong submissions before the first `AC` add a time penalty (`+5 min`), updating rankings in real time.

### Non-Functional Requirements (NFR)
1. **Zero-Trust Sandbox Isolation:** Every submission is **arbitrary untrusted code** that may attempt fork bombs, `rm -rf /`, SSRF/metadata probing, `/proc` snooping, or infinite `stdout` floods. Zero host escapes permitted.
2. **Low Verdict Latency:** `< 2 s p95` for `Run Code` and `< 5 s p95` for `Submit` under normal load.
3. **100x Contest Burst Resilience:** Survive Saturday/Sunday weekly contest spikes without dropping submissions or starving interactive users; degrade gracefully via queue prioritization and auto-scaling.
4. **Fair & Deterministic Resource Metering:** Time/memory measurements must be immune to noisy neighbors (dedicated CPU cores / cgroups isolation, deterministic CPU vs wall-clock limits).

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll focus on the core code execution and contest engine for an online judge—supporting ~500K DAU and 100x weekly contest spikes—deep-diving into Linux/microVM sandboxing, priority queuing + code-hash caching, compile-once verdict evaluation, and Redis ZSET contest scoring. Does that align with what you'd like to explore?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Traffic & Contest Burst Math
- **Baseline:** `500K DAU` $\times$ `5` submissions/runs per user = **2.5M executions/day** ($\sim \mathbf{29\text{ QPS}}$ avg, `~100 QPS` evening peak).
- **Weekly Contest Spike:** `100K` concurrent contestants submitting within a 5-minute window (e.g., Q1 + Q2 burst or final 5 minutes):
  - $100{,}000 / 300\text{ s} \approx \mathbf{333\text{ QPS}}$ sustained, with **~1,000 QPS** instantaneous spikes at contest start/finish!
  - *(Note: 100x baseline average of ~10 QPS off-peak $\rightarrow$ 1,000 QPS burst!)*

### Sandbox Worker Pool Sizing (Little's Law)
- Average `Submit` job (compile + 50 testcases) takes $W = \mathbf{1.5\text{ s}}$ CPU time on 1 dedicated vCPU.
- Baseline peak (`100 QPS`): $L = 100 \times 1.5 = \mathbf{150\text{ worker slots}}$.
- Contest burst (`500 QPS` sustained): $L_{\text{contest}} = 500 \times 1.5 = \mathbf{750\text{–}1{,}000\text{ concurrent sandbox slots}}$.
- Using `8-vCPU` bare-metal/VM judge hosts (pinning 1 vCPU per active sandbox for accurate timing): **~125–150 judge nodes** (pre-scaled 10 min before contest kickoff via scheduled auto-scaling!).

### Storage & Testcase Caching
- `3,000` problems $\times$ `~10 MB` of hidden input/expected output files = **~30 GB total testcase corpus**!
  - **Key Insight:** `30–100 GB` fits **100% on local NVMe SSD** of every judge worker node (synced lazily from S3/GCS + cached via LRU), avoiding network I/O during testcase grading!
- Submissions DB (`1 KB` metadata + `2 KB` code = `3 KB` $\times 2.5\text{M/day} = \mathbf{7.5\text{ GB/day}}$ $\approx \mathbf{2.7\text{ TB/year}}$).

---

## 3. APIs & Data Model (09–13 min)

### Core APIs
- `POST /v1/submissions` (supports `mode: "RUN" | "SUBMIT"`, `problem_id`, `language`, `source_code`, `custom_input?`, `contest_id?`) $\rightarrow$ `202 Accepted { submission_id, queue_position }`.
- `GET /v1/submissions/{submission_id}` $\rightarrow$ `{ status, verdict, runtime_ms, memory_kb, passed_cases, total_cases, compile_error?, failing_case_preview? }`.
- `GET /v1/submissions/{submission_id}/stream` $\rightarrow$ **Server-Sent Events (SSE)** pushing real-time progress (`QUEUED -> COMPILING -> RUNNING (18/50) -> AC`).
- `GET /v1/contests/{contest_id}/leaderboard?page=1&limit=50` $\rightarrow$ Paginated rank, score, penalty, per-problem solve times.

### Verdict Taxonomy
| Code | Meaning | Trigger Condition |
| :--- | :--- | :--- |
| **`AC`** | Accepted | All testcases pass within time & memory limits |
| **`WA`** | Wrong Answer | Program exited `0` cleanly, but stdout $\neq$ expected output |
| **`TLE`** | Time Limit Exceeded | CPU time (or wall timeout) exceeded `time_limit_ms` (e.g. `2000 ms`) |
| **`MLE`** | Memory Limit Exceeded | Peak RSS / cgroup `memory.peak` exceeded `memory_limit_mb` (e.g. `256 MB`) |
| **`RE`** | Runtime Error | Non-zero exit code or signal (`SIGSEGV`, `SIGFPE`, `SIGABRT`, uncaught exception) |
| **`CE`** | Compilation Error | Compiler failed (`g++`, `javac`, `rustc`) or compile timeout exceeded |

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    User(["Coder Browser / IDE"]) -->|"HTTPS / SSE"| GW["API Gateway\n(Auth + Per-User Rate Limit)"]
    GW -->|"POST /submissions"| SubSvc["Submission Service\n(Validate + Code-Hash Cache Check)"]
    SubSvc <-->|"Persist Submission & Code"| SubDB[("Postgres\n(Sharded by user_id)")]
    SubSvc <-->|"Cache Hit Lookup\n(sha256(problem+lang+code))"| Cache[("Redis Result Cache")]

    SubSvc -->|"Enqueue by Priority\n(RUN > CONTEST > PRACTICE)"| Queues["Priority Job Queues\n(Kafka / RabbitMQ Topics)"]
    Queues -->|"Pull Batch / Lease"| Workers["Judge Worker Pool\n(Isolated Sandboxes: nsjail / Firecracker)"]

    Workers <-->|"Lazy Sync & Local NVMe LRU"| TestStore[("Testcase Blob Store\nS3/GCS -> Worker NVMe SSD")]
    Workers -->|"Publish Verdict Event"| ResultBus["Verdict Event Stream\n(Kafka / Redis PubSub)"]

    ResultBus -->|"Update Status"| SubSvc
    ResultBus -->|"Push Live Update"| SSE["SSE / WebSocket Gateway"]
    SSE -.->|"Verdict Stream"| User
    ResultBus -->|"Contest AC/WA"| LB["Leaderboard Service\n(Redis ZSET + Postgres Audit)"]
```

### End-to-End Submission Flow
1. **Ingress & Deduplication:** `Submission Service` enforces per-user cooldown (e.g., 1 submit / 2s), computes `sha256(problem_id + language + normalized_code)`, and returns an instant cached verdict if an identical **public practice** submission was already graded (disabled or strictly scoped for unique judge telemetry if needed, safe for identical deterministic code!).
2. **Priority Queuing:** Enqueues the job to the appropriate priority lane (`P0: RUN_CODE`, `P1: CONTEST`, `P2: PRACTICE`).
3. **Isolated Execution:** A `Judge Worker` pulls the job, ensures the problem's testcases are cached on its **local NVMe SSD**, compiles once (if compiled language) inside a compile sandbox, and runs each testcase inside a locked-down execution sandbox.
4. **Streaming & Scoring:** Worker emits final verdict to `ResultBus`, updating `SubDB`, pushing real-time status to the user via `SSE`, and—if `contest_id` is present—atomically updating the `Redis ZSET` leaderboard.

---

## 5. Deep Dive #1: Sandboxing & Security (17–24 min)

Running arbitrary user code is an **adversarial security problem**. Rely on **defense-in-depth** across 5 layers:

### 5.1 Kernel-Level Isolation (`nsjail` / `isolate` / Bubblewrap)
1. **Linux Namespaces:**
   - `CLONE_NEWPID`: Submitted code sees itself as `PID 1`; cannot `kill()` or `ptrace()` worker daemon processes.
   - `CLONE_NEWNET`: Empty network namespace (**no NIC, no DNS, no outbound sockets**—blocks reverse shells and cloud metadata `169.254.169.254` theft).
   - `CLONE_NEWNS` + `pivot_root`: Minimal **read-only** rootfs (`/usr`, `/lib`, compiler runtime) + tiny size-capped `tmpfs` `/tmp` (`16 MB`, `noexec`). Zero access to host files or other testcases!
   - `CLONE_NEWIPC`, `CLONE_NEWUTS`, `CLONE_NEWUSER`: Unprivileged UID mapping inside sandbox.
2. **cgroups v2 Resource Enforcement:**
   - `cpu.max` + CPU core pinning (`cpuset.cpus`): Prevents noisy neighbors from skewing runtime benchmarks.
   - `memory.max` + `memory.swap.max = 0`: Disables swap (swap makes slow OOM look like TLE!) and tracks exact `memory.peak` RSS.
   - `pids.max = 32` (or `1` for single-threaded problems): Instantly neuters `while(1) fork();` **fork bombs**!
3. **seccomp-bpf Syscall Whitelist:**
   - Default-**DENY** all ~350+ Linux syscalls; allow only ~40 safe syscalls (`read`, `write`, `brk`, `mmap`, `exit_group`, `clock_gettime`, etc.). Block `socket`, `connect`, `ptrace`, `mount`, `kexec_load`, and `clone` (unless language runtime needs threads).

### 5.2 Firecracker / gVisor vs. Hardened Linux Containers
| Approach | Startup Overhead | Security Boundary | Best Use Case |
| :--- | :--- | :--- | :--- |
| **`nsjail` / `isolate` (Namespaces + cgroups + seccomp)** | **`~5–15 ms`** | Shared host Linux kernel (seccomp mitigates) | **Ultra-fast competitive programming** (used by Codeforces, IOI, DMOJ). |
| **gVisor (`runsc`)** | `~50–100 ms` | User-space Go kernel intercepts syscalls | Strong syscall isolation with container ergonomics. |
| **Firecracker MicroVM** | `~125 ms` (snapshot) | **Dedicated guest kernel via KVM** | **Highest multi-tenant isolation** for untrusted arbitrary shell/multi-process sandboxes. |

> **Interview Gold:** *Pair `nsjail` inside ephemeral Firecracker/gVisor VMs for defense-in-depth, OR run `nsjail` on dedicated single-purpose judge hosts with hardened kernels and zero IAM credentials on the instance!*

### 5.3 Classic Judge Exploits & Defenses
- **Output Flood (`while(1) printf("AAAA");`):** Pipe `stdout`/`stderr` through a bounded reader capping output at e.g. **`10 MB`** (`RLIMIT_FSIZE` + pipe byte counter); truncate and immediately terminate with `OLE`/`RE`/`WA` so disks and queues don't fill.
- **Compiler Bomb (`#include </dev/urandom>` or C++ template recursion):** Run **compilation itself inside a sandbox** with a strict `10 s` timeout, `512 MB` RAM cap, and `50 MB` binary size limit!
- **Wall-Clock Sleep Attack (`sleep(1000)`):** Consumes `0 ms` CPU time! Enforce **both** `CPU_TIME_LIMIT` (e.g., `2.0 s`) **and** `WALL_TIME_LIMIT = max(2 * CPU_LIMIT, 5.0 s)` so sleeping processes are killed cleanly.

---

## 6. Deep Dive #2: Job Queuing & Contest Burst Handling (24–31 min)

### 6.1 Multi-Tier Priority Queues
Not all jobs are equal! Separate Kafka topics / RabbitMQ priority queues with dedicated + elastic workers:
1. **`P0 — Interactive Run Code`:** Runs only 1–3 sample cases (`~200 ms`). Guarantee **reserved capacity** (e.g., 20% of workers always prioritize `P0`) so IDE users never feel frozen during a contest!
2. **`P1 — Live Contest Submissions`:** Strict SLO during the 90-minute contest window; auto-scale worker fleet **10 minutes pre-contest** via predictive schedule.
3. **`P2 — Practice / Background Rejudge`:** Can tolerate `5–15 s` queuing during a contest spike without hurting live UX.

### 6.2 Pre-Warmed Language Runtime Pools & Code-Hash Caching
- **JVM / Node / Python Cold-Start Tax:** Booting a fresh JVM takes `400–800 ms`, which would dominate a `100 ms` problem!
  - **Fix:** Maintain **pre-warmed sandboxed runtime pools** (e.g., pre-initialized Python/Node/JVM template microVMs or Zygote-style warm worker processes reset cleanly between runs, or subtract fixed runtime startup baseline).
- **Submission Deduplication / Result Caching:**
  - During contests or viral daily challenges, thousands of users copy-paste identical starter or solution code!
  - Key: `sha256(problem_id + ":" + testcase_bundle_version + ":" + language + ":" + normalized_code)`.
  - On cache hit (with TTL), skip compilation & sandbox execution completely—return cached verdict in **`< 10 ms`**! *(Note: invalidate automatically whenever `testcase_bundle_version` bumps!)*

### 6.3 Backpressure & Graceful Degradation
- If queue lag exceeds `10 s`:
  - Shed or defer `P2` background rejudges.
  - Enforce per-user active submission cap (`max 1 in-flight submission per user`—prevents double-click spam from doubling contest load!).
  - Return `429 Too Many Requests` with `Retry-After: 3` if a user spams submit.

---

## 7. Deep Dive #3: Verdict Engine & Live Contest Leaderboard (31–36 min)

### 7.1 Compile-Once, Run-Many Execution Pipeline
```mermaid
sequenceDiagram
    autonumber
    participant W as Judge Worker
    participant SSD as Local NVMe Testcases
    participant SB as Sandbox (cgroups + seccomp)

    W->>W: Check Local NVMe for problem_id@version (pull S3 on miss)
    W->>SB: Compile source (10s / 512MB cap)
    alt Compile Error
        SB-->>W: stderr + exit!=0 -> Return CE immediately
    end
    loop For testcase i = 1..N (Early Exit on Fail!)
        W->>SB: Exec binary with stdin = testcase_i.in
        SB-->>W: exit_code, cpu_ms, wall_ms, peak_rss_kb, stdout (<=10MB)
        W->>W: Check TLE -> MLE -> RE -> Comparator(stdout, expected_i)
        alt Verdict != AC
            W-->>W: Short-circuit remaining testcases! Return failing verdict
        end
    end
    W-->>W: All N passed -> Return AC (max_cpu_ms, max_rss_kb)
```
- **Short-Circuit Optimization:** Fail fast on the **first** non-`AC` testcase! If a brute-force $O(N^2)$ solution fails testcase #4 with `TLE`, don't waste 46 more runs!
- **Output Comparator Nuances:** Support **exact token/whitespace-normalized diff** (ignore trailing spaces/newlines) and **floating-point tolerance** (`abs(a - b) <= 1e-6`), plus pluggable **custom checker binaries** (for problems with multiple valid answers, also executed in a sandbox!).

### 7.2 Real-Time Contest Leaderboard (Redis `ZSET` Composite Scoring)
- **Contest Rules:** Rank by **higher total score** first, then **lower total penalty time** (`sum(ac_time_sec) + 300 * wrong_attempts_before_first_ac`).
- **Redis Sorted Set (`ZSET`) Trick:** A Redis `ZSET` only sorts by a single `double` (`float64`, 53 bits of exact integer precision $\approx 9 \times 10^{15}$). Encode `(score, penalty)` into one monotonic float:
  $$\text{composite\_score} = \text{total\_points} \times 10^9 + (10^9 - 1 - \text{penalty\_seconds})$$
  - Higher `total_points` dominates `10^9`.
  - For equal `total_points`, smaller `penalty_seconds` produces a **larger** `10^9 - 1 - penalty_seconds`, so `ZREVRANGE leaderboard 0 49` returns the exact top 50 in **$O(\log N + K)$ (< 1 ms)** for `100K+` contestants!
- **Persistence & Idempotency:** Store canonical per-user `(problem_id -> solved, wrong_count, solve_time)` in Postgres/Redis Hash so duplicate `ResultBus` events are idempotent before calling `ZADD`.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class JudgeEngine {
        -SubmissionQueue queue
        -SandboxExecutor executor
        -Map~String, SubmissionResult~ resultCache
        +submit(Submission) String
        +processNext() Optional~SubmissionResult~
    }
    class SubmissionQueue {
        -List~HeapEntry~ heap
        +enqueue(Submission) void
        +dequeue() Optional~Submission~
    }
    class SandboxConfig {
        +int cpuTimeLimitMs
        +int wallTimeLimitMs
        +int memoryLimitKb
        +int maxOutputBytes
        +int maxPids
        +bool networkEnabled
        +FrozenSet~String~ allowedSyscalls
    }
    class SandboxExecutor {
        <<interface>>
        +compile(language, source, config) CompileResult
        +runTestcase(artifact, stdinData, config) ExecutionOutcome
    }
    class ContestLeaderboard {
        -Map~String, ContestantState~ states
        +recordSubmission(userId, problemId, points, verdict, elapsedSec) void
        +topK(k) List~LeaderboardEntry~
        +compositeScore(totalPoints, penaltySec) int
    }

    JudgeEngine --> SubmissionQueue : priority dispatch
    JudgeEngine --> SandboxExecutor : compile-once run-many
    SandboxExecutor ..> SandboxConfig : enforces
    JudgeEngine ..> ContestLeaderboard : updates on contest verdict
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Priority Heap Queue (`SubmissionQueue`):** Orders by `(priority_tier, sequence_number)` (`RUN_CODE = 0`, `CONTEST = 1`, `PRACTICE = 2`), guaranteeing FIFO fairness within each tier and zero starvation for interactive users.
2. **Code-Hash Result Deduplication (`JudgeEngine`):** Computes deterministic SHA-256 over `(problem_id, testcase_version, language, normalized_code)` to short-circuit duplicate submissions.
3. **Hardened Sandbox Abstraction (`SandboxExecutor` + `SandboxConfig`):** Enforces syscall allowlists, network disabled, CPU/wall timeouts, peak memory bounds, and bounded `stdout` capture (truncating output floods cleanly), supporting both real isolated subprocess execution and deterministic simulation.
4. **Composite-Score Leaderboard (`ContestLeaderboard`):** Uses `total_points * 1e9 + (1e9 - 1 - penalty_sec)` matching Redis `ZSET` semantics, accurately tracking per-problem first-`AC` timestamps and ignoring submissions after a problem is already solved.

*(See runnable reference implementation in [online_coding_platform_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/online_coding_platform_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Golden Signals:** Queue depth & wait time per priority tier (`P0`/`P1`/`P2`), sandbox cold-start latency, verdict distribution spike (sudden `CE`/`RE` jump signals broken compiler image!), worker CPU steal (`%st`), and cache hit rate.
- **Pre-Contest Readiness:** Pre-scale judge nodes `T-15 min` before contest start; pre-warm problem testcases onto worker NVMe SSDs so the first burst doesn't thundering-herd S3.
- **Frozen Leaderboard & Rejudging:** Support hiding live rankings in the final 15 minutes (ICPC-style) and asynchronous **rejudge** jobs if a broken testcase is discovered post-contest.

### Top 10 Rapid-Fire Interview Follow-ups
1. **How do you stop a fork bomb inside user code?**
   - Set cgroups v2 `pids.max` (e.g. `1` or `32`) + `RLIMIT_NPROC` inside a `PID` namespace. The 2nd `fork()` immediately fails with `EAGAIN` without touching host PIDs.
2. **Why measure `CPU time` instead of `wall-clock time`—and why do you still need a wall-clock cap?**
   - CPU time prevents OS scheduling jitter from causing false `TLE`s, while a secondary wall-clock watchdog (`max(2 * cpu_limit, 5s)`) prevents `sleep(9999)` from hanging a worker forever.
3. **Why disable swap inside the judge cgroup?**
   - If a submission allocates `300 MB` with a `256 MB` limit and swap is enabled, paging to disk slows it down into a misleading `TLE` instead of an immediate `MLE`.
4. **How do you prevent users from reading hidden testcases or other users' solutions?**
   - Run with `CLONE_NEWNS` + `pivot_root` into an isolated empty working directory; pass testcase input via `stdin` pipe (never expose the testcase directory inside the sandbox mount!).
5. **What if a user prints 5 GB of `"a"` in an infinite loop?**
   - Cap pipe read bytes at e.g. `10 MB` (and `RLIMIT_FSIZE`), close the pipe, `SIGKILL` the sandbox, and return `RE`/`WA` (Output Limit Exceeded).
6. **How do you avoid Java/Python startup overhead biasing runtime limits?**
   - Either provide language-specific multipliers (`C++: 1x`, `Java: 2x`, `Python: 3–5x`) or run a pre-warmed sandboxed runtime process that loads the runtime once before reading testcase stdin.
7. **How do you make sure a Redis `ZSET` handles ties fairly when two users have the same score?**
   - Encode `score * 10^9 + (10^9 - 1 - penalty_sec)` into the ZSET score so lower penalty yields a higher score; optionally subtract `last_ac_timestamp_ms` for sub-second tie-breaking.
8. **What happens if a user submits the exact same problem twice in a contest—first `WA`, then `AC`, then `WA` again?**
   - Only wrong submissions **before** the first `AC` add the `+5 min` penalty; once a problem is `AC` for a user, subsequent submissions do not erase the `AC` or add penalty.
9. **How do you handle a worker dying mid-evaluation?**
   - Queue uses visibility timeouts / ack-on-completion (`Kafka` consumer group or `RabbitMQ` manual ack). If a worker crashes before acking, another worker re-claims and grades the submission cleanly.
10. **How do you prevent cheating/plagiarism in contests?**
    - Run asynchronous post-contest AST/token-n-gram similarity (MOSS-style Winnowing fingerprinting) over `AC` submissions—never on the synchronous grading hot path!

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we decouple submission ingestion from untrusted execution via **priority job queues** (`Run Code > Contest > Practice`), short-circuiting duplicates via a **code-hash result cache**. Judge workers grade **compile-once, run-many** testcases cached on **local NVMe SSDs** inside locked-down sandboxes combining **Linux namespaces, cgroups v2 (CPU/RAM/no-swap/PIDs), seccomp-bpf syscall allowlists, zero networking, and bounded stdout** (or Firecracker microVMs for maximum isolation). Verdicts stream back over **SSE**, while contest `AC`/`WA` events atomically update a **Redis ZSET** composite-score leaderboard in sub-millisecond time—sustaining **100x contest spikes** cleanly."*
