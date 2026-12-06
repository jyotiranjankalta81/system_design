"""Low-Level Design (LLD) reference implementation for a CI/CD Platform.

Covers all core building blocks from the HLD:
1. Pipeline DAG Parser & Topological Scheduler (`PipelineDAG`, `JobSpec`):
   - Validates acyclicity via Kahn's algorithm (rejects cycles before scheduling).
   - Evaluates dependencies (`needs`) and conditional expressions (`ALWAYS`, `ON_SUCCESS`, `ON_FAILURE`).
2. Concurrency Group Cancellation (`ConcurrencyManager`):
   - Enforces `cancel_in_progress` per concurrency group so stale PR commits cancel immediately.
3. Ephemeral Runner Pool (`RunnerPool`, `RunnerSlot`):
   - Label + CPU/memory resource matching (smallest-fit bin packing) with lease/release tracking.
4. Content-Addressable Artifact & Dependency Cache (`ArtifactCache`):
   - SHA-256 content-addressed storage with `restore_keys` prefix fallback and branch scope isolation.
5. Streaming Secret Masker (`SecretMasker`):
   - Redacts raw secrets plus Base64/URL-encoded variants across log lines and chunk boundaries.
6. Progressive Deployment Strategies (`RollingDeployment`, `BlueGreenDeployment`, `CanaryDeployment`):
   - Supports health-metric verification and automated rollback on error/latency spikes.
"""

from __future__ import annotations

import base64
import hashlib
import urllib.parse
from abc import ABC, abstractmethod
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models & Job States
# ---------------------------------------------------------------------------


class JobState(Enum):
    PENDING = "PENDING"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    CANCELLED = "CANCELLED"


class RunState(Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class RunCondition(Enum):
    ON_SUCCESS = "ON_SUCCESS"
    ON_FAILURE = "ON_FAILURE"
    ALWAYS = "ALWAYS"


class CycleDetectedError(ValueError):
    """Raised when a pipeline DAG contains a dependency cycle."""


@dataclass(frozen=True)
class ResourceSpec:
    cpu_cores: int = 2
    memory_mb: int = 4096
    labels: FrozenSet[str] = frozenset({"ubuntu-24.04"})


@dataclass
class JobSpec:
    job_id: str
    needs: Tuple[str, ...] = ()
    resources: ResourceSpec = field(default_factory=ResourceSpec)
    condition: RunCondition = RunCondition.ON_SUCCESS
    cache_key: Optional[str] = None
    restore_keys: Tuple[str, ...] = ()
    command: Optional[Callable[["JobExecutionContext"], Tuple[bool, List[str]]]] = None


@dataclass
class PipelineSpec:
    pipeline_name: str
    jobs: Tuple[JobSpec, ...]
    branch: str = "main"
    concurrency_group: Optional[str] = None
    cancel_in_progress: bool = False


@dataclass
class JobRuntime:
    spec: JobSpec
    state: JobState = JobState.PENDING
    runner_id: Optional[str] = None
    attempt: int = 0
    logs: List[str] = field(default_factory=list)


@dataclass
class PipelineRun:
    run_id: str
    spec: PipelineSpec
    state: RunState = RunState.RUNNING
    jobs: Dict[str, JobRuntime] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# 2. Pipeline DAG Parser & Topological Scheduler
# ---------------------------------------------------------------------------


class PipelineDAG:
    """Validates job dependency graph and determines runnable/skippable jobs."""

    def __init__(self, jobs: Sequence[JobSpec]) -> None:
        self._nodes: Dict[str, JobSpec] = {}
        for job in jobs:
            if job.job_id in self._nodes:
                raise ValueError(f"Duplicate job_id: {job.job_id}")
            self._nodes[job.job_id] = job

        self._dependents: Dict[str, List[str]] = defaultdict(list)
        self._in_degree: Dict[str, int] = {jid: 0 for jid in self._nodes}

        for job in jobs:
            for dep in job.needs:
                if dep not in self._nodes:
                    raise ValueError(f"Job '{job.job_id}' depends on unknown job '{dep}'")
                self._dependents[dep].append(job.job_id)
                self._in_degree[job.job_id] += 1

        self.topo_order: List[str] = self._validate_and_toposort()

    def _validate_and_toposort(self) -> List[str]:
        in_deg = dict(self._in_degree)
        queue: deque[str] = deque(sorted(jid for jid, deg in in_deg.items() if deg == 0))
        order: List[str] = []

        while queue:
            curr = queue.popleft()
            order.append(curr)
            for nxt in sorted(self._dependents[curr]):
                in_deg[nxt] -= 1
                if in_deg[nxt] == 0:
                    queue.append(nxt)

        if len(order) != len(self._nodes):
            remaining = sorted(set(self._nodes.keys()) - set(order))
            raise CycleDetectedError(f"Cycle detected involving jobs: {remaining}")
        return order

    def evaluate_pending_jobs(self, run: PipelineRun) -> Tuple[List[str], List[str]]:
        """Return (jobs_to_queue, jobs_to_skip) based on upstream terminal states."""
        to_queue: List[str] = []
        to_skip: List[str] = []
        terminal = {JobState.SUCCEEDED, JobState.FAILED, JobState.SKIPPED, JobState.CANCELLED}

        for job_id in self.topo_order:
            jr = run.jobs[job_id]
            if jr.state != JobState.PENDING:
                continue

            deps = jr.spec.needs
            if not deps:
                to_queue.append(job_id)
                continue

            dep_states = [run.jobs[d].state for d in deps]
            if not all(s in terminal for s in dep_states):
                continue

            has_failure = any(s in {JobState.FAILED, JobState.CANCELLED} for s in dep_states)
            has_skipped = any(s == JobState.SKIPPED for s in dep_states)

            cond = jr.spec.condition
            if cond == RunCondition.ALWAYS:
                to_queue.append(job_id)
            elif cond == RunCondition.ON_FAILURE:
                if has_failure:
                    to_queue.append(job_id)
                else:
                    to_skip.append(job_id)
            else:  # ON_SUCCESS
                if has_failure or has_skipped:
                    to_skip.append(job_id)
                else:
                    to_queue.append(job_id)

        return to_queue, to_skip


# ---------------------------------------------------------------------------
# 3. Concurrency Group Manager
# ---------------------------------------------------------------------------


class ConcurrencyManager:
    """Tracks active/pending runs per concurrency group and triggers cancellations."""

    def __init__(self) -> None:
        self._active_by_group: Dict[str, str] = {}
        self._queued_by_group: Dict[str, Optional[str]] = {}

    def register(self, group: str, run_id: str, cancel_in_progress: bool) -> Tuple[bool, List[str]]:
        """Register a run in `group`.

        Returns (can_start_immediately, run_ids_to_cancel).
        """
        to_cancel: List[str] = []
        active = self._active_by_group.get(group)

        if active is None:
            self._active_by_group[group] = run_id
            return True, to_cancel

        if cancel_in_progress:
            to_cancel.append(active)
            superseded = self._queued_by_group.pop(group, None)
            if superseded:
                to_cancel.append(superseded)
            self._active_by_group[group] = run_id
            return True, to_cancel

        # Wait behind active run; supersede any older waiting run (latest wins)
        prev_queued = self._queued_by_group.get(group)
        if prev_queued:
            to_cancel.append(prev_queued)
        self._queued_by_group[group] = run_id
        return False, to_cancel

    def complete(self, group: str, run_id: str) -> Optional[str]:
        """Release active slot and return next queued run_id to promote, if any."""
        if self._active_by_group.get(group) == run_id:
            del self._active_by_group[group]
            nxt = self._queued_by_group.pop(group, None)
            if nxt:
                self._active_by_group[group] = nxt
                return nxt
        elif self._queued_by_group.get(group) == run_id:
            self._queued_by_group[group] = None
        return None


# ---------------------------------------------------------------------------
# 4. Ephemeral Runner Pool (Label + Resource Bin Packing)
# ---------------------------------------------------------------------------


@dataclass
class RunnerSlot:
    runner_id: str
    cpu_cores: int
    memory_mb: int
    labels: FrozenSet[str]
    warm: bool = True
    busy: bool = False
    assigned_job: Optional[str] = None


class RunnerPool:
    """Matches queued jobs to ephemeral runners using smallest-fit resource allocation."""

    def __init__(self) -> None:
        self._runners: Dict[str, RunnerSlot] = {}

    def add_runner(self, slot: RunnerSlot) -> None:
        self._runners[slot.runner_id] = slot

    def acquire(self, req: ResourceSpec, job_id: str) -> Optional[RunnerSlot]:
        candidates = [
            r
            for r in self._runners.values()
            if not r.busy
            and req.labels.issubset(r.labels)
            and r.cpu_cores >= req.cpu_cores
            and r.memory_mb >= req.memory_mb
        ]
        if not candidates:
            return None

        # Prefer warm runners and smallest capacity that still fits (bin packing)
        candidates.sort(key=lambda r: (not r.warm, r.cpu_cores, r.memory_mb, r.runner_id))
        chosen = candidates[0]
        chosen.busy = True
        chosen.assigned_job = job_id
        return chosen

    def release(self, runner_id: str, ephemeral_recycle: bool = True) -> None:
        slot = self._runners.get(runner_id)
        if slot:
            slot.busy = False
            slot.assigned_job = None
            slot.warm = not ephemeral_recycle  # Recycled runner returns fresh


# ---------------------------------------------------------------------------
# 5. Content-Addressable Artifact & Build Cache
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CacheEntry:
    cache_key: str
    content_digest: str
    payload: bytes
    scope: str


class ArtifactCache:
    """Content-addressable store with restore-keys fallback and branch scope isolation."""

    def __init__(self) -> None:
        self._blobs: Dict[str, bytes] = {}  # sha256 -> bytes
        self._key_index: Dict[Tuple[str, str], CacheEntry] = {}  # (scope, key) -> entry
        self._insertion_order: List[Tuple[str, str]] = []  # newest appended last

    @staticmethod
    def digest(payload: bytes) -> str:
        return hashlib.sha256(payload).hexdigest()

    def put(self, key: str, payload: bytes, scope: str = "main") -> CacheEntry:
        content_digest = self.digest(payload)
        self._blobs[content_digest] = payload
        entry = CacheEntry(cache_key=key, content_digest=content_digest, payload=payload, scope=scope)
        idx_key = (scope, key)
        if idx_key in self._key_index:
            self._insertion_order.remove(idx_key)
        self._key_index[idx_key] = entry
        self._insertion_order.append(idx_key)
        return entry

    def get(
        self,
        key: str,
        restore_keys: Sequence[str] = (),
        readable_scopes: Sequence[str] = ("main",),
    ) -> Tuple[Optional[CacheEntry], str]:
        """Lookup exact key across readable_scopes, then longest-order restore_keys prefix.

        Returns (entry, match_type) where match_type is 'EXACT' | 'RESTORE_KEY' | 'MISS'.
        """
        for scope in readable_scopes:
            entry = self._key_index.get((scope, key))
            if entry is not None:
                return entry, "EXACT"

        # Prefix fallback in restore_keys priority order, preferring newest match
        for prefix in restore_keys:
            for scope in readable_scopes:
                for idx_scope, idx_key in reversed(self._insertion_order):
                    if idx_scope == scope and idx_key.startswith(prefix):
                        return self._key_index[(idx_scope, idx_key)], "RESTORE_KEY"

        return None, "MISS"

    @property
    def unique_blob_count(self) -> int:
        return len(self._blobs)


# ---------------------------------------------------------------------------
# 6. Secret Masker (Raw + Encoded + Chunk-Boundary Safe)
# ---------------------------------------------------------------------------


class SecretMasker:
    """Redacts registered secrets and common encodings from streaming build logs."""

    REDACTED = "***"

    def __init__(self, secrets: Sequence[str] = ()) -> None:
        self._variants: List[str] = []
        self._max_len = 0
        for s in secrets:
            self.add_secret(s)

    def add_secret(self, secret: str) -> None:
        if not secret or len(secret) < 3:
            return
        candidates = {
            secret,
            base64.b64encode(secret.encode("utf-8")).decode("ascii"),
            urllib.parse.quote(secret, safe=""),
        }
        for c in candidates:
            if c not in self._variants:
                self._variants.append(c)
                if len(c) > self._max_len:
                    self._max_len = len(c)
        # Longest first prevents partial masking artifacts
        self._variants.sort(key=len, reverse=True)

    def mask(self, text: str) -> str:
        out = text
        for secret in self._variants:
            if secret in out:
                out = out.replace(secret, self.REDACTED)
        return out

    def mask_stream(self, chunks: Sequence[str]) -> str:
        """Mask across chunk boundaries using a sliding overlap tail buffer."""
        if not chunks:
            return ""
        if self._max_len <= 1:
            return self.mask("".join(chunks))

        overlap = self._max_len - 1
        carry = ""
        emitted: List[str] = []

        for chunk in chunks:
            combined = self.mask(carry + chunk)
            if len(combined) > overlap:
                emitted.append(combined[:-overlap])
                carry = combined[-overlap:]
            else:
                carry = combined

        emitted.append(self.mask(carry))
        return "".join(emitted)


# ---------------------------------------------------------------------------
# 7. Progressive Deployment Strategies & Auto-Rollback
# ---------------------------------------------------------------------------


class DeploymentStatus(Enum):
    SUCCEEDED = "SUCCEEDED"
    ROLLED_BACK = "ROLLED_BACK"


@dataclass(frozen=True)
class HealthMetrics:
    error_rate: float
    p99_latency_ms: float


@dataclass(frozen=True)
class DeploymentResult:
    strategy: str
    status: DeploymentStatus
    active_version: str
    traffic_split: Dict[str, int]
    steps_executed: List[str]
    rollback_reason: Optional[str] = None


class DeploymentStrategy(ABC):
    @abstractmethod
    def execute(
        self,
        current_version: str,
        target_version: str,
        probe_fn: Callable[[str, int], HealthMetrics],
    ) -> DeploymentResult:
        pass


class RollingDeployment(DeploymentStrategy):
    def __init__(self, batches: int = 3, max_error_rate: float = 0.02) -> None:
        self.batches = batches
        self.max_error_rate = max_error_rate

    def execute(
        self,
        current_version: str,
        target_version: str,
        probe_fn: Callable[[str, int], HealthMetrics],
    ) -> DeploymentResult:
        steps: List[str] = []
        for idx in range(1, self.batches + 1):
            pct = round(idx * 100 / self.batches)
            steps.append(f"rolling_batch_{idx}:{pct}%")
            metrics = probe_fn(target_version, pct)
            if metrics.error_rate > self.max_error_rate:
                return DeploymentResult(
                    strategy="Rolling",
                    status=DeploymentStatus.ROLLED_BACK,
                    active_version=current_version,
                    traffic_split={current_version: 100, target_version: 0},
                    steps_executed=steps,
                    rollback_reason=f"error_rate {metrics.error_rate:.3f} > {self.max_error_rate:.3f}",
                )
        return DeploymentResult(
            strategy="Rolling",
            status=DeploymentStatus.SUCCEEDED,
            active_version=target_version,
            traffic_split={target_version: 100},
            steps_executed=steps,
        )


class BlueGreenDeployment(DeploymentStrategy):
    def __init__(self, max_error_rate: float = 0.01, max_p99_ms: float = 250.0) -> None:
        self.max_error_rate = max_error_rate
        self.max_p99_ms = max_p99_ms

    def execute(
        self,
        current_version: str,
        target_version: str,
        probe_fn: Callable[[str, int], HealthMetrics],
    ) -> DeploymentResult:
        steps = [f"provision_green:{target_version}", "smoke_test_green"]
        smoke = probe_fn(target_version, 0)
        if smoke.error_rate > self.max_error_rate or smoke.p99_latency_ms > self.max_p99_ms:
            return DeploymentResult(
                strategy="BlueGreen",
                status=DeploymentStatus.ROLLED_BACK,
                active_version=current_version,
                traffic_split={current_version: 100, target_version: 0},
                steps_executed=steps,
                rollback_reason=f"green smoke failed: err={smoke.error_rate:.3f}, p99={smoke.p99_latency_ms:.1f}ms",
            )
        steps.append(f"cutover_lb_100pct:{target_version}")
        return DeploymentResult(
            strategy="BlueGreen",
            status=DeploymentStatus.SUCCEEDED,
            active_version=target_version,
            traffic_split={target_version: 100},
            steps_executed=steps,
        )


class CanaryDeployment(DeploymentStrategy):
    def __init__(
        self,
        canary_steps: Sequence[int] = (10, 50, 100),
        max_error_rate: float = 0.01,
        max_p99_ms: float = 300.0,
    ) -> None:
        self.canary_steps = tuple(canary_steps)
        self.max_error_rate = max_error_rate
        self.max_p99_ms = max_p99_ms

    def execute(
        self,
        current_version: str,
        target_version: str,
        probe_fn: Callable[[str, int], HealthMetrics],
    ) -> DeploymentResult:
        steps: List[str] = []
        for weight in self.canary_steps:
            steps.append(f"canary_weight:{weight}%")
            metrics = probe_fn(target_version, weight)
            if metrics.error_rate > self.max_error_rate or metrics.p99_latency_ms > self.max_p99_ms:
                steps.append("drain_canary_0%")
                return DeploymentResult(
                    strategy="Canary",
                    status=DeploymentStatus.ROLLED_BACK,
                    active_version=current_version,
                    traffic_split={current_version: 100, target_version: 0},
                    steps_executed=steps,
                    rollback_reason=(
                        f"canary {weight}% breached gate: "
                        f"err={metrics.error_rate:.3f}, p99={metrics.p99_latency_ms:.1f}ms"
                    ),
                )

        return DeploymentResult(
            strategy="Canary",
            status=DeploymentStatus.SUCCEEDED,
            active_version=target_version,
            traffic_split={target_version: 100},
            steps_executed=steps,
        )


# ---------------------------------------------------------------------------
# 8. CI/CD Orchestrator Coordinator
# ---------------------------------------------------------------------------


@dataclass
class JobExecutionContext:
    run_id: str
    job_id: str
    branch: str
    cache: ArtifactCache
    masker: SecretMasker
    raw_logs: List[str] = field(default_factory=list)

    def log(self, line: str) -> None:
        self.raw_logs.append(self.masker.mask(line))


class CICDOrchestrator:
    """Coordinates DAG validation, concurrency cancellation, runner scheduling, and execution."""

    def __init__(self, runner_pool: RunnerPool, cache: ArtifactCache) -> None:
        self.runner_pool = runner_pool
        self.cache = cache
        self.concurrency = ConcurrencyManager()
        self.runs: Dict[str, PipelineRun] = {}
        self._dags: Dict[str, PipelineDAG] = {}
        self._maskers: Dict[str, SecretMasker] = {}
        self._run_seq = 0

    def trigger_pipeline(self, spec: PipelineSpec, secrets: Sequence[str] = ()) -> PipelineRun:
        dag = PipelineDAG(spec.jobs)  # Validates cycles immediately
        self._run_seq += 1
        run_id = f"run-{self._run_seq}"

        run = PipelineRun(
            run_id=run_id,
            spec=spec,
            state=RunState.RUNNING,
            jobs={j.job_id: JobRuntime(spec=j) for j in spec.jobs},
        )
        self.runs[run_id] = run
        self._dags[run_id] = dag
        self._maskers[run_id] = SecretMasker(secrets)

        if spec.concurrency_group:
            can_start, cancel_ids = self.concurrency.register(
                spec.concurrency_group, run_id, spec.cancel_in_progress
            )
            for cid in cancel_ids:
                self.cancel_run(cid)
            if not can_start:
                run.state = RunState.PENDING
                return run

        self._advance_dag(run)
        return run

    def cancel_run(self, run_id: str) -> None:
        run = self.runs.get(run_id)
        if not run or run.state in {RunState.SUCCEEDED, RunState.FAILED, RunState.CANCELLED}:
            return
        run.state = RunState.CANCELLED
        for jr in run.jobs.values():
            if jr.state in {JobState.PENDING, JobState.QUEUED, JobState.RUNNING}:
                if jr.runner_id:
                    self.runner_pool.release(jr.runner_id)
                    jr.runner_id = None
                jr.state = JobState.CANCELLED
        if run.spec.concurrency_group:
            promoted = self.concurrency.complete(run.spec.concurrency_group, run_id)
            if promoted and promoted in self.runs:
                self.runs[promoted].state = RunState.RUNNING
                self._advance_dag(self.runs[promoted])

    def _advance_dag(self, run: PipelineRun) -> None:
        if run.state != RunState.RUNNING:
            return
        dag = self._dags[run.run_id]
        to_queue, to_skip = dag.evaluate_pending_jobs(run)
        for jid in to_skip:
            run.jobs[jid].state = JobState.SKIPPED
        for jid in to_queue:
            run.jobs[jid].state = JobState.QUEUED
        # Re-evaluate in case skipping unlocked a downstream ALWAYS job
        if to_skip:
            to_queue2, to_skip2 = dag.evaluate_pending_jobs(run)
            for jid in to_skip2:
                run.jobs[jid].state = JobState.SKIPPED
            for jid in to_queue2:
                run.jobs[jid].state = JobState.QUEUED

        # Check terminal pipeline state
        terminal = {JobState.SUCCEEDED, JobState.FAILED, JobState.SKIPPED, JobState.CANCELLED}
        if all(jr.state in terminal for jr in run.jobs.values()):
            any_failed = any(jr.state == JobState.FAILED for jr in run.jobs.values())
            run.state = RunState.FAILED if any_failed else RunState.SUCCEEDED
            if run.spec.concurrency_group:
                promoted = self.concurrency.complete(run.spec.concurrency_group, run.run_id)
                if promoted and promoted in self.runs:
                    self.runs[promoted].state = RunState.RUNNING
                    self._advance_dag(self.runs[promoted])

    def dispatch_one_step(self, execution_order_log: Optional[List[str]] = None) -> int:
        """Assign QUEUED jobs to available runners and execute them synchronously."""
        executed = 0
        for run in list(self.runs.values()):
            if run.state != RunState.RUNNING:
                continue
            dag = self._dags[run.run_id]
            masker = self._maskers[run.run_id]

            for jid in dag.topo_order:
                jr = run.jobs[jid]
                if jr.state != JobState.QUEUED:
                    continue
                slot = self.runner_pool.acquire(jr.spec.resources, f"{run.run_id}:{jid}")
                if slot is None:
                    continue

                jr.state = JobState.RUNNING
                jr.runner_id = slot.runner_id
                jr.attempt += 1

                ctx = JobExecutionContext(
                    run_id=run.run_id,
                    job_id=jid,
                    branch=run.spec.branch,
                    cache=self.cache,
                    masker=masker,
                )
                ok = True
                lines: List[str] = []
                if jr.spec.command is not None:
                    ok, lines = jr.spec.command(ctx)
                for line in lines:
                    ctx.log(line)
                jr.logs.extend(ctx.raw_logs)

                # If cancelled concurrently mid-step, preserve CANCELLED
                if jr.state == JobState.RUNNING:
                    jr.state = JobState.SUCCEEDED if ok else JobState.FAILED
                self.runner_pool.release(slot.runner_id)
                jr.runner_id = None
                executed += 1
                if execution_order_log is not None:
                    execution_order_log.append(jid)

            self._advance_dag(run)
        return executed

    def run_until_idle(self, run_id: str, execution_order_log: Optional[List[str]] = None) -> PipelineRun:
        while self.runs[run_id].state in {RunState.PENDING, RunState.RUNNING}:
            progressed = self.dispatch_one_step(execution_order_log)
            if progressed == 0:
                break
        return self.runs[run_id]


# ---------------------------------------------------------------------------
# 9. Verification & Self-Tests
# ---------------------------------------------------------------------------


def run_tests() -> None:
    # 1. Cycle detection rejects invalid DAGs before execution
    cyclic_jobs = (
        JobSpec("a", needs=("c",)),
        JobSpec("b", needs=("a",)),
        JobSpec("c", needs=("b",)),
    )
    try:
        PipelineDAG(cyclic_jobs)
        raise AssertionError("Expected CycleDetectedError")
    except CycleDetectedError:
        pass

    # 2. Setup runner pool + content-addressable cache
    pool = RunnerPool()
    pool.add_runner(RunnerSlot("vm-small-1", cpu_cores=2, memory_mb=4096, labels=frozenset({"ubuntu-24.04"})))
    pool.add_runner(RunnerSlot("vm-gpu-1", cpu_cores=8, memory_mb=32768, labels=frozenset({"ubuntu-24.04", "gpu"})))
    cache = ArtifactCache()
    orch = CICDOrchestrator(pool, cache)

    # 3. DAG topological order + conditional steps + cache hit + secret masking
    secret_token = "ghp_SuperSecretToken98765"
    b64_secret = base64.b64encode(secret_token.encode()).decode()

    def build_cmd(ctx: JobExecutionContext) -> Tuple[bool, List[str]]:
        ctx.cache.put("pip-3.12-lockV1", b"wheel-bytes-v1", scope="main")
        return True, [f"Deploying with token={secret_token}", f"Encoded={b64_secret}"]

    def test_cmd(ctx: JobExecutionContext) -> Tuple[bool, List[str]]:
        entry, match = ctx.cache.get("pip-3.12-lockV2", restore_keys=("pip-3.12-",), readable_scopes=("main",))
        assert entry is not None and match == "RESTORE_KEY"
        assert entry.payload == b"wheel-bytes-v1"
        return False, ["unit tests failed on assertion"]

    def notify_cmd(ctx: JobExecutionContext) -> Tuple[bool, List[str]]:
        return True, ["Sent failure alert to Slack"]

    spec = PipelineSpec(
        pipeline_name="core-ci",
        jobs=(
            JobSpec("deploy", needs=("test",), condition=RunCondition.ON_SUCCESS),
            JobSpec("notify", needs=("test",), condition=RunCondition.ON_FAILURE, command=notify_cmd),
            JobSpec("test", needs=("build",), command=test_cmd),
            JobSpec("build", command=build_cmd),
        ),
    )

    order: List[str] = []
    run1 = orch.trigger_pipeline(spec, secrets=[secret_token])
    orch.run_until_idle(run1.run_id, execution_order_log=order)

    # build runs first, then test (fails), deploy is SKIPPED, notify (ON_FAILURE) runs!
    assert order == ["build", "test", "notify"], f"Unexpected order: {order}"
    assert run1.jobs["build"].state == JobState.SUCCEEDED
    assert run1.jobs["test"].state == JobState.FAILED
    assert run1.jobs["deploy"].state == JobState.SKIPPED
    assert run1.jobs["notify"].state == JobState.SUCCEEDED
    assert run1.state == RunState.FAILED

    # Verify secret masking (both raw and base64)
    joined_logs = "\n".join(run1.jobs["build"].logs)
    assert secret_token not in joined_logs
    assert b64_secret not in joined_logs
    assert "***" in joined_logs

    # 4. Chunk-boundary secret masking
    masker = SecretMasker(["TOP_SECRET_KEY_42"])
    streamed = masker.mask_stream(["auth=TOP_SEC", "RET_KEY_42 done"])
    assert streamed == "auth=*** done", f"Chunk boundary leak: {streamed}"

    # 5. Content-addressable deduplication + scope isolation
    e1 = cache.put("key-a", b"identical-blob", scope="main")
    e2 = cache.put("key-b", b"identical-blob", scope="pr-99")
    assert e1.content_digest == e2.content_digest
    # Reading only from "main" cannot see "pr-99" poisoned entry
    miss_entry, miss_kind = cache.get("key-b", readable_scopes=("main",))
    assert miss_entry is None and miss_kind == "MISS"

    # 6. Concurrency group cancellation (`cancel_in_progress=True`)
    pr_spec = PipelineSpec(
        pipeline_name="pr-ci",
        concurrency_group="pr-42",
        cancel_in_progress=True,
        jobs=(JobSpec("lint"), JobSpec("test", needs=("lint",))),
    )
    pr_run_1 = orch.trigger_pipeline(pr_spec)
    assert pr_run_1.state == RunState.RUNNING
    pr_run_2 = orch.trigger_pipeline(pr_spec)
    assert pr_run_1.state == RunState.CANCELLED
    assert pr_run_1.jobs["lint"].state == JobState.CANCELLED
    assert pr_run_2.state == RunState.RUNNING
    orch.run_until_idle(pr_run_2.run_id)
    assert pr_run_2.state == RunState.SUCCEEDED

    # 7. Deployment Strategies: Canary Auto-Rollback on Error Spike + BlueGreen + Rolling
    canary = CanaryDeployment(canary_steps=(10, 50, 100), max_error_rate=0.01, max_p99_ms=250.0)
    canary_res = canary.execute(
        "v1.4.0",
        "v1.5.0",
        probe_fn=lambda ver, pct: HealthMetrics(error_rate=0.002 if pct <= 10 else 0.045, p99_latency_ms=120.0),
    )
    assert canary_res.status == DeploymentStatus.ROLLED_BACK
    assert canary_res.active_version == "v1.4.0"
    assert canary_res.traffic_split == {"v1.4.0": 100, "v1.5.0": 0}
    assert "drain_canary_0%" in canary_res.steps_executed

    bg = BlueGreenDeployment()
    bg_ok = bg.execute("v1.4.0", "v1.5.1", probe_fn=lambda ver, pct: HealthMetrics(0.001, 90.0))
    assert bg_ok.status == DeploymentStatus.SUCCEEDED and bg_ok.active_version == "v1.5.1"

    rolling = RollingDeployment(batches=3)
    roll_ok = rolling.execute("v1.5.1", "v1.6.0", probe_fn=lambda ver, pct: HealthMetrics(0.005, 110.0))
    assert roll_ok.status == DeploymentStatus.SUCCEEDED and len(roll_ok.steps_executed) == 3

    print(
        "All CI/CD Platform LLD tests passed "
        "(DAG Topo/Cycle, Conditional Steps, Secret Masking + Chunk Boundary, "
        "CAS Cache + Scope Isolation, Concurrency Cancel, Canary Auto-Rollback)."
    )


if __name__ == "__main__":
    run_tests()
