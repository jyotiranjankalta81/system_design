"""Low-Level Design (LLD) reference implementation for a Distributed Job Scheduler.

Demonstrates:
- Scheduling Strategies (`ScheduleStrategy`): `OneTimeSchedule`, `IntervalSchedule`,
  and `SimpleCronSchedule` (step/exact minute+hour cron parsing)
- Retry & Backoff Strategies (`BackoffStrategy`): `FixedBackoff` and
  `ExponentialJitterBackoff` (AWS-style Full Jitter) + transient vs permanent error routing
- Strict Execution State Machine (`JobStatus`, `ALLOWED_TRANSITIONS`)
- Partitioned Coordination (`LeaseCoordinator`) with TTL leases, Rendezvous-style
  balanced assignment, and monotonically increasing **Fencing Tokens**
- Thread-safe `InMemoryJobStore` supporting:
  - Idempotent job submission (`(tenant_id, idempotency_key)`)
  - Time-bucketed lookahead polling (`partition_id`, `time_bucket`)
  - Atomic execution claiming with `fencing_token` increment
  - Heartbeat renewal, fencing-token verification on commit, zombie lease reaping
  - Automatic recurring next-run scheduling (idempotent by `(job_id, scheduled_at_ms)`)
  - Dead-Letter Queue (DLQ) & replay
- `SchedulerNode` (lookahead min-heap + reaper + priority dispatch queue) and
  `WorkerNode` (bounded concurrency, heartbeats, failure/retry/DLQ handling)
"""

from __future__ import annotations

import hashlib
import heapq
import queue
import random
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Errors, Clock & Deterministic Hashing
# ---------------------------------------------------------------------------

class SchedulerError(Exception):
    """Base exception for distributed job scheduler operations."""


class StaleFencingTokenError(SchedulerError):
    """Raised when a zombie worker/node acts with an outdated fencing token."""


class InvalidStateTransitionError(SchedulerError):
    """Raised on illegal JobStatus state machine transitions."""


class PermanentJobError(SchedulerError):
    """Raised by handlers for non-retryable failures (routes straight to DLQ)."""


def deterministic_partition(job_id: str, num_partitions: int) -> int:
    """Map job_id deterministically to a logical partition [0, num_partitions)."""
    if num_partitions <= 0:
        raise ValueError("num_partitions must be positive")
    digest = hashlib.blake2b(job_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big", signed=False) % num_partitions


def minute_bucket(timestamp_ms: int) -> int:
    """Quantize epoch milliseconds into 1-minute time buckets."""
    return timestamp_ms // 60_000


class SimulatedClock:
    """Thread-safe deterministic clock for testing without time.sleep()."""

    def __init__(self, initial_ms: int = 1_700_000_000_000) -> None:
        self._lock = threading.Lock()
        self._now_ms = initial_ms

    def __call__(self) -> int:
        with self._lock:
            return self._now_ms

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("SimulatedClock cannot move backward")
        with self._lock:
            self._now_ms += delta_ms
            return self._now_ms


# ---------------------------------------------------------------------------
# 2. Domain Models & State Machine
# ---------------------------------------------------------------------------

class JobStatus(Enum):
    SCHEDULED = "SCHEDULED"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    DEAD_LETTERED = "DEAD_LETTERED"
    CANCELLED = "CANCELLED"


ALLOWED_TRANSITIONS: Dict[JobStatus, Set[JobStatus]] = {
    JobStatus.SCHEDULED: {JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.CANCELLED},
    JobStatus.QUEUED: {JobStatus.RUNNING, JobStatus.SCHEDULED, JobStatus.CANCELLED},
    JobStatus.RUNNING: {
        JobStatus.SUCCEEDED,
        JobStatus.SCHEDULED,      # Retry or lease-expiry reap
        JobStatus.DEAD_LETTERED,
        JobStatus.CANCELLED,
    },
    JobStatus.SUCCEEDED: set(),
    JobStatus.DEAD_LETTERED: {JobStatus.SCHEDULED},  # Operator DLQ replay
    JobStatus.CANCELLED: set(),
}


class Priority(Enum):
    HIGH = 0
    DEFAULT = 1
    LOW = 2


# ---------------------------------------------------------------------------
# 3. Scheduling Strategies (Strategy Pattern)
# ---------------------------------------------------------------------------

class ScheduleStrategy(ABC):
    """Computes the next scheduled execution timestamp (epoch ms)."""

    @abstractmethod
    def initial_run_at(self, created_at_ms: int) -> Optional[int]:
        """Return first scheduled run timestamp."""

    @abstractmethod
    def next_run_after(self, previous_scheduled_ms: int, now_ms: int) -> Optional[int]:
        """Return next scheduled run timestamp, or None for one-time jobs."""


class OneTimeSchedule(ScheduleStrategy):
    def __init__(self, run_at_ms: int) -> None:
        self.run_at_ms = run_at_ms

    def initial_run_at(self, created_at_ms: int) -> Optional[int]:
        return max(self.run_at_ms, created_at_ms)

    def next_run_after(self, previous_scheduled_ms: int, now_ms: int) -> Optional[int]:
        return None


class IntervalSchedule(ScheduleStrategy):
    def __init__(self, interval_ms: int, start_at_ms: Optional[int] = None) -> None:
        if interval_ms <= 0:
            raise ValueError("interval_ms must be positive")
        self.interval_ms = interval_ms
        self.start_at_ms = start_at_ms

    def initial_run_at(self, created_at_ms: int) -> Optional[int]:
        if self.start_at_ms is not None:
            return self.start_at_ms
        return created_at_ms + self.interval_ms

    def next_run_after(self, previous_scheduled_ms: int, now_ms: int) -> Optional[int]:
        # Fixed-delay style from previous schedule, skipping missed past ticks (RUN_LATEST)
        candidate = previous_scheduled_ms + self.interval_ms
        if candidate <= now_ms:
            skipped = ((now_ms - candidate) // self.interval_ms) + 1
            candidate += skipped * self.interval_ms
        return candidate


class SimpleCronSchedule(ScheduleStrategy):
    """Minimal UTC minute/hour cron schedule supporting `*`, `*/N`, or integer fields.

    Format: `<minute> <hour>` (e.g. `*/5 *`, `0 12`, `30 *`).
    """

    def __init__(self, expr: str) -> None:
        parts = expr.strip().split()
        if len(parts) != 2:
            raise ValueError("SimpleCronSchedule expects '<minute> <hour>'")
        self._minutes = self._parse_field(parts[0], 0, 59)
        self._hours = self._parse_field(parts[1], 0, 23)

    @staticmethod
    def _parse_field(token: str, min_val: int, max_val: int) -> Set[int]:
        if token == "*":
            return set(range(min_val, max_val + 1))
        if token.startswith("*/"):
            step = int(token[2:])
            if step <= 0:
                raise ValueError("Cron step must be positive")
            return set(range(min_val, max_val + 1, step))
        val = int(token)
        if not (min_val <= val <= max_val):
            raise ValueError(f"Cron field {val} out of [{min_val}, {max_val}]")
        return {val}

    def initial_run_at(self, created_at_ms: int) -> Optional[int]:
        return self._find_next_minute(created_at_ms)

    def next_run_after(self, previous_scheduled_ms: int, now_ms: int) -> Optional[int]:
        anchor = max(previous_scheduled_ms, now_ms)
        return self._find_next_minute(anchor + 60_000)

    def _find_next_minute(self, from_ms: int) -> int:
        # Align to next whole minute >= from_ms
        base_min = ((from_ms + 59_999) // 60_000) * 60_000
        for offset_min in range(0, 24 * 60 + 1):
            ts_ms = base_min + offset_min * 60_000
            tm = time.gmtime(ts_ms / 1000.0)
            if tm.tm_min in self._minutes and tm.tm_hour in self._hours:
                return ts_ms
        raise SchedulerError("No valid cron run found within 24 hours")


# ---------------------------------------------------------------------------
# 4. Retry & Backoff Strategies (Strategy Pattern)
# ---------------------------------------------------------------------------

class BackoffStrategy(ABC):
    """Computes retry delay in milliseconds given 1-based failed attempt count."""

    @abstractmethod
    def compute_delay_ms(self, attempt: int) -> int:
        """Return delay in ms before the next attempt."""


class FixedBackoff(BackoffStrategy):
    def __init__(self, delay_ms: int) -> None:
        if delay_ms < 0:
            raise ValueError("delay_ms must be non-negative")
        self.delay_ms = delay_ms

    def compute_delay_ms(self, attempt: int) -> int:
        return self.delay_ms


class ExponentialJitterBackoff(BackoffStrategy):
    """Exponential backoff with AWS Full Jitter: uniform(0, min(max, base * 2^(attempt-1)))."""

    def __init__(
        self,
        base_delay_ms: int = 1000,
        max_delay_ms: int = 60_000,
        rng: Optional[random.Random] = None,
    ) -> None:
        if base_delay_ms <= 0 or max_delay_ms < base_delay_ms:
            raise ValueError("Invalid backoff bounds")
        self.base_delay_ms = base_delay_ms
        self.max_delay_ms = max_delay_ms
        self._rng = rng or random.Random()

    def compute_delay_ms(self, attempt: int) -> int:
        exp = max(0, attempt - 1)
        cap = min(self.max_delay_ms, self.base_delay_ms * (2 ** min(exp, 30)))
        return self._rng.randint(0, cap)


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 3
    backoff: BackoffStrategy = field(default_factory=ExponentialJitterBackoff)

    def next_retry_delay_ms(self, failed_attempt: int) -> Optional[int]:
        """Return retry delay if retries remain; None if exhausted (DLQ)."""
        if failed_attempt > self.max_retries:
            return None
        return self.backoff.compute_delay_ms(failed_attempt)


# ---------------------------------------------------------------------------
# 5. Job Definition & Job Execution Records
# ---------------------------------------------------------------------------

@dataclass
class JobDefinition:
    job_id: str
    tenant_id: str
    idempotency_key: str
    handler_name: str
    payload: Dict[str, Any]
    schedule: ScheduleStrategy
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    priority: Priority = Priority.DEFAULT
    lease_ttl_ms: int = 30_000
    is_active: bool = True
    created_at_ms: int = 0


@dataclass
class JobExecution:
    execution_id: str
    job_id: str
    tenant_id: str
    partition_id: int
    status: JobStatus
    scheduled_at_ms: int
    next_run_at_ms: int
    time_bucket: int
    priority: Priority = Priority.DEFAULT
    attempt: int = 1
    fencing_token: int = 0
    worker_id: Optional[str] = None
    lease_expiry_ms: Optional[int] = None
    last_error: Optional[str] = None
    updated_at_ms: int = 0

    def copy(self) -> "JobExecution":
        return JobExecution(
            execution_id=self.execution_id,
            job_id=self.job_id,
            tenant_id=self.tenant_id,
            partition_id=self.partition_id,
            status=self.status,
            scheduled_at_ms=self.scheduled_at_ms,
            next_run_at_ms=self.next_run_at_ms,
            time_bucket=self.time_bucket,
            priority=self.priority,
            attempt=self.attempt,
            fencing_token=self.fencing_token,
            worker_id=self.worker_id,
            lease_expiry_ms=self.lease_expiry_ms,
            last_error=self.last_error,
            updated_at_ms=self.updated_at_ms,
        )


# ---------------------------------------------------------------------------
# 6. Coordination Service (Partition Leases + Monotonic Fencing Tokens)
# ---------------------------------------------------------------------------

@dataclass
class PartitionLease:
    partition_id: int
    owner_id: str
    fencing_token: int
    expires_at_ms: int


class LeaseCoordinator:
    """Simulates etcd/ZooKeeper partition ownership with TTL leases & fencing tokens."""

    def __init__(
        self,
        num_partitions: int = 16,
        lease_ttl_ms: int = 15_000,
        clock_ms: Optional[Callable[[], int]] = None,
    ) -> None:
        if num_partitions <= 0 or lease_ttl_ms <= 0:
            raise ValueError("num_partitions and lease_ttl_ms must be positive")
        self.num_partitions = num_partitions
        self.lease_ttl_ms = lease_ttl_ms
        self._clock_ms = clock_ms or (lambda: int(time.monotonic() * 1000))
        self._lock = threading.Lock()
        self._nodes_last_seen: Dict[str, int] = {}
        self._leases: Dict[int, PartitionLease] = {}
        self._token_seq = 0

    def register_or_heartbeat_node(self, node_id: str) -> None:
        now = self._clock_ms()
        with self._lock:
            self._nodes_last_seen[node_id] = now

    def _active_nodes_locked(self, now_ms: int) -> List[str]:
        expired = [nid for nid, seen in self._nodes_last_seen.items() if now_ms - seen > self.lease_ttl_ms]
        for nid in expired:
            del self._nodes_last_seen[nid]
        return sorted(self._nodes_last_seen.keys())

    @staticmethod
    def _rendezvous_owner(partition_id: int, nodes: List[str]) -> str:
        best_node = nodes[0]
        best_score = -1
        for node_id in nodes:
            digest = hashlib.blake2b(f"{partition_id}:{node_id}".encode("utf-8"), digest_size=8).digest()
            score = int.from_bytes(digest, byteorder="big", signed=False)
            if score > best_score:
                best_score = score
                best_node = node_id
        return best_node

    def acquire_or_renew_partitions(self, node_id: str) -> Dict[int, int]:
        """Claim/renew partitions assigned to `node_id`; returns {partition_id: fencing_token}."""
        now = self._clock_ms()
        with self._lock:
            self._nodes_last_seen[node_id] = now
            active_nodes = self._active_nodes_locked(now)
            if node_id not in active_nodes:
                return {}

            owned: Dict[int, int] = {}
            for pid in range(self.num_partitions):
                target_owner = self._rendezvous_owner(pid, active_nodes)
                current = self._leases.get(pid)

                # Renew if this node already owns a live lease and remains the target owner
                if current and current.owner_id == node_id and current.expires_at_ms > now:
                    if target_owner == node_id:
                        current.expires_at_ms = now + self.lease_ttl_ms
                        owned[pid] = current.fencing_token
                    else:
                        # Gracefully release so new owner can take over after expiry or immediately
                        del self._leases[pid]
                elif target_owner == node_id and (current is None or current.expires_at_ms <= now):
                    self._token_seq += 1
                    lease = PartitionLease(
                        partition_id=pid,
                        owner_id=node_id,
                        fencing_token=self._token_seq,
                        expires_at_ms=now + self.lease_ttl_ms,
                    )
                    self._leases[pid] = lease
                    owned[pid] = lease.fencing_token
            return owned

    def verify_partition_owner(self, partition_id: int, node_id: str, fencing_token: int) -> bool:
        now = self._clock_ms()
        with self._lock:
            lease = self._leases.get(partition_id)
            return (
                lease is not None
                and lease.owner_id == node_id
                and lease.fencing_token == fencing_token
                and lease.expires_at_ms > now
            )


# ---------------------------------------------------------------------------
# 7. Durable Job Store (Transactional State + Fencing Token Enforcement)
# ---------------------------------------------------------------------------

class InMemoryJobStore:
    """Thread-safe simulation of the sharded Job DB with CAS fencing checks."""

    def __init__(
        self,
        num_partitions: int = 16,
        clock_ms: Optional[Callable[[], int]] = None,
    ) -> None:
        self.num_partitions = num_partitions
        self._clock_ms = clock_ms or (lambda: int(time.monotonic() * 1000))
        self._lock = threading.RLock()
        self._jobs: Dict[str, JobDefinition] = {}
        self._idempotency_index: Dict[Tuple[str, str], str] = {}
        self._executions: Dict[str, JobExecution] = {}
        self._recurring_run_keys: Set[Tuple[str, int]] = set()
        self._dlq: List[JobExecution] = []

    @staticmethod
    def _transition(exec_rec: JobExecution, new_status: JobStatus, now_ms: int) -> None:
        if new_status not in ALLOWED_TRANSITIONS[exec_rec.status]:
            raise InvalidStateTransitionError(
                f"Cannot transition {exec_rec.execution_id} from {exec_rec.status.value} to {new_status.value}"
            )
        exec_rec.status = new_status
        exec_rec.updated_at_ms = now_ms

    def submit_job(self, job: JobDefinition) -> Tuple[JobDefinition, JobExecution, bool]:
        """Persist JobDefinition + initial JobExecution idempotently.

        Returns `(job, initial_execution, created_new)`.
        """
        now = self._clock_ms()
        with self._lock:
            idem_key = (job.tenant_id, job.idempotency_key)
            existing_job_id = self._idempotency_index.get(idem_key)
            if existing_job_id is not None:
                existing_job = self._jobs[existing_job_id]
                # Return latest execution for this job
                execs = [e for e in self._executions.values() if e.job_id == existing_job_id]
                execs.sort(key=lambda e: e.scheduled_at_ms)
                return existing_job, execs[-1].copy(), False

            job.created_at_ms = now
            first_run = job.schedule.initial_run_at(now)
            if first_run is None:
                raise SchedulerError("Schedule produced no initial run timestamp")

            self._jobs[job.job_id] = job
            self._idempotency_index[idem_key] = job.job_id

            execution = self._create_execution_locked(job, scheduled_at_ms=first_run, now_ms=now)
            return job, execution.copy(), True

    def _create_execution_locked(
        self, job: JobDefinition, scheduled_at_ms: int, now_ms: int
    ) -> JobExecution:
        dedup_key = (job.job_id, scheduled_at_ms)
        if dedup_key in self._recurring_run_keys:
            for e in self._executions.values():
                if e.job_id == job.job_id and e.scheduled_at_ms == scheduled_at_ms:
                    return e

        self._recurring_run_keys.add(dedup_key)
        pid = deterministic_partition(job.job_id, self.num_partitions)
        exec_id = f"exec_{uuid.uuid4().hex[:12]}"
        execution = JobExecution(
            execution_id=exec_id,
            job_id=job.job_id,
            tenant_id=job.tenant_id,
            partition_id=pid,
            status=JobStatus.SCHEDULED,
            scheduled_at_ms=scheduled_at_ms,
            next_run_at_ms=scheduled_at_ms,
            time_bucket=minute_bucket(scheduled_at_ms),
            priority=job.priority,
            attempt=1,
            fencing_token=0,
            updated_at_ms=now_ms,
        )
        self._executions[exec_id] = execution
        return execution

    def cancel_job(self, job_id: str) -> int:
        """Deactivate a job and cancel any non-terminal executions."""
        now = self._clock_ms()
        cancelled = 0
        with self._lock:
            job = self._jobs.get(job_id)
            if not job:
                return 0
            job.is_active = False
            for exec_rec in self._executions.values():
                if exec_rec.job_id == job_id and exec_rec.status in {
                    JobStatus.SCHEDULED,
                    JobStatus.QUEUED,
                    JobStatus.RUNNING,
                }:
                    self._transition(exec_rec, JobStatus.CANCELLED, now)
                    cancelled += 1
        return cancelled

    def prefetch_due_executions(
        self, partitions: Iterable[int], horizon_ms: int, limit: int = 500
    ) -> List[JobExecution]:
        """Lookahead query on `(partition_id, status, time_bucket, next_run_at_ms)`."""
        now = self._clock_ms()
        max_bucket = minute_bucket(horizon_ms)
        partition_set = set(partitions)
        due: List[JobExecution] = []

        with self._lock:
            candidates = [
                e
                for e in self._executions.values()
                if e.partition_id in partition_set
                and e.status == JobStatus.SCHEDULED
                and e.time_bucket <= max_bucket
                and e.next_run_at_ms <= horizon_ms
                and self._jobs[e.job_id].is_active
            ]
            candidates.sort(key=lambda e: (e.next_run_at_ms, e.priority.value))
            for exec_rec in candidates[:limit]:
                self._transition(exec_rec, JobStatus.QUEUED, now)
                due.append(exec_rec.copy())
        return due

    def claim_execution(self, execution_id: str, worker_id: str) -> Optional[JobExecution]:
        """Atomically transition QUEUED/SCHEDULED -> RUNNING and increment fencing_token."""
        now = self._clock_ms()
        with self._lock:
            exec_rec = self._executions.get(execution_id)
            if exec_rec is None:
                return None
            job = self._jobs[exec_rec.job_id]
            if not job.is_active or exec_rec.status not in {JobStatus.QUEUED, JobStatus.SCHEDULED}:
                return None

            self._transition(exec_rec, JobStatus.RUNNING, now)
            exec_rec.fencing_token += 1
            exec_rec.worker_id = worker_id
            exec_rec.lease_expiry_ms = now + job.lease_ttl_ms
            return exec_rec.copy()

    def renew_heartbeat(self, execution_id: str, worker_id: str, fencing_token: int) -> bool:
        """Extend lease ONLY if job is RUNNING and fencing_token matches."""
        now = self._clock_ms()
        with self._lock:
            exec_rec = self._executions.get(execution_id)
            if exec_rec is None or exec_rec.status != JobStatus.RUNNING:
                return False
            if exec_rec.fencing_token != fencing_token or exec_rec.worker_id != worker_id:
                raise StaleFencingTokenError(
                    f"Worker {worker_id} stale token {fencing_token} (current {exec_rec.fencing_token})"
                )
            job = self._jobs[exec_rec.job_id]
            if not job.is_active:
                return False
            exec_rec.lease_expiry_ms = now + job.lease_ttl_ms
            exec_rec.updated_at_ms = now
            return True

    def commit_success(self, execution_id: str, worker_id: str, fencing_token: int) -> Optional[JobExecution]:
        """Commit SUCCEEDED and idempotently schedule next recurring run if applicable."""
        now = self._clock_ms()
        with self._lock:
            exec_rec = self._require_valid_running_locked(execution_id, worker_id, fencing_token)
            self._transition(exec_rec, JobStatus.SUCCEEDED, now)
            exec_rec.lease_expiry_ms = None

            job = self._jobs[exec_rec.job_id]
            if job.is_active:
                next_ts = job.schedule.next_run_after(exec_rec.scheduled_at_ms, now)
                if next_ts is not None:
                    next_exec = self._create_execution_locked(job, scheduled_at_ms=next_ts, now_ms=now)
                    return next_exec.copy()
            return None

    def commit_failure(
        self,
        execution_id: str,
        worker_id: str,
        fencing_token: int,
        error_msg: str,
        permanent: bool = False,
    ) -> JobStatus:
        """Handle execution failure: schedule retry with backoff+jitter or route to DLQ."""
        now = self._clock_ms()
        with self._lock:
            exec_rec = self._require_valid_running_locked(execution_id, worker_id, fencing_token)
            exec_rec.last_error = error_msg
            exec_rec.lease_expiry_ms = None
            exec_rec.worker_id = None
            job = self._jobs[exec_rec.job_id]

            if not permanent:
                delay_ms = job.retry_policy.next_retry_delay_ms(exec_rec.attempt)
                if delay_ms is not None:
                    exec_rec.attempt += 1
                    exec_rec.next_run_at_ms = now + delay_ms
                    exec_rec.time_bucket = minute_bucket(exec_rec.next_run_at_ms)
                    self._transition(exec_rec, JobStatus.SCHEDULED, now)
                    return JobStatus.SCHEDULED

            self._transition(exec_rec, JobStatus.DEAD_LETTERED, now)
            self._dlq.append(exec_rec.copy())
            return JobStatus.DEAD_LETTERED

    def reap_expired_leases(self, partitions: Iterable[int]) -> int:
        """Reset RUNNING jobs whose worker lease expired (zombie / crashed workers)."""
        now = self._clock_ms()
        partition_set = set(partitions)
        reaped = 0

        with self._lock:
            for exec_rec in list(self._executions.values()):
                if (
                    exec_rec.partition_id in partition_set
                    and exec_rec.status == JobStatus.RUNNING
                    and exec_rec.lease_expiry_ms is not None
                    and exec_rec.lease_expiry_ms <= now
                ):
                    job = self._jobs[exec_rec.job_id]
                    exec_rec.last_error = f"Lease expired on worker {exec_rec.worker_id}"
                    exec_rec.lease_expiry_ms = None
                    exec_rec.worker_id = None

                    delay_ms = job.retry_policy.next_retry_delay_ms(exec_rec.attempt)
                    if delay_ms is not None:
                        exec_rec.attempt += 1
                        exec_rec.next_run_at_ms = now + delay_ms
                        exec_rec.time_bucket = minute_bucket(exec_rec.next_run_at_ms)
                        self._transition(exec_rec, JobStatus.SCHEDULED, now)
                    else:
                        self._transition(exec_rec, JobStatus.DEAD_LETTERED, now)
                        self._dlq.append(exec_rec.copy())
                    reaped += 1
        return reaped

    def replay_dlq(self, execution_id: str) -> JobExecution:
        """Operator replay of a DEAD_LETTERED execution."""
        now = self._clock_ms()
        with self._lock:
            exec_rec = self._executions.get(execution_id)
            if exec_rec is None or exec_rec.status != JobStatus.DEAD_LETTERED:
                raise SchedulerError(f"Execution {execution_id} is not in DEAD_LETTERED state")
            exec_rec.attempt = 1
            exec_rec.last_error = None
            exec_rec.next_run_at_ms = now
            exec_rec.time_bucket = minute_bucket(now)
            self._transition(exec_rec, JobStatus.SCHEDULED, now)
            self._dlq = [d for d in self._dlq if d.execution_id != execution_id]
            return exec_rec.copy()

    def _require_valid_running_locked(
        self, execution_id: str, worker_id: str, fencing_token: int
    ) -> JobExecution:
        exec_rec = self._executions.get(execution_id)
        if exec_rec is None:
            raise SchedulerError(f"Unknown execution {execution_id}")
        if exec_rec.status != JobStatus.RUNNING or exec_rec.fencing_token != fencing_token:
            raise StaleFencingTokenError(
                f"Rejected stale commit from {worker_id} (token={fencing_token}, "
                f"current_token={exec_rec.fencing_token}, status={exec_rec.status.value})"
            )
        return exec_rec

    def get_job(self, job_id: str) -> Optional[JobDefinition]:
        with self._lock:
            return self._jobs.get(job_id)

    def get_execution(self, execution_id: str) -> Optional[JobExecution]:
        with self._lock:
            rec = self._executions.get(execution_id)
            return rec.copy() if rec else None

    def list_executions(self, job_id: str) -> List[JobExecution]:
        with self._lock:
            res = [e.copy() for e in self._executions.values() if e.job_id == job_id]
            res.sort(key=lambda e: (e.scheduled_at_ms, e.attempt))
            return res

    def dlq_entries(self) -> List[JobExecution]:
        with self._lock:
            return [e.copy() for e in self._dlq]


# ---------------------------------------------------------------------------
# 8. Priority Execution Queue, Scheduler Node & Worker Node
# ---------------------------------------------------------------------------

class PriorityExecutionQueue:
    """Decoupled broker queue (simulates Kafka/SQS priority topics)."""

    def __init__(self) -> None:
        self._pq: queue.PriorityQueue[Tuple[int, int, str]] = queue.PriorityQueue()
        self._seq = 0
        self._lock = threading.Lock()

    def publish(self, execution: JobExecution) -> None:
        with self._lock:
            self._seq += 1
            seq = self._seq
        self._pq.put((execution.priority.value, seq, execution.execution_id))

    def poll(self, timeout_s: float = 0.05) -> Optional[str]:
        try:
            _, _, exec_id = self._pq.get(timeout=timeout_s)
            return exec_id
        except queue.Empty:
            return None

    def size(self) -> int:
        return self._pq.qsize()


class SchedulerNode:
    """Partition-owning scheduler with lookahead min-heap and zombie reaper."""

    def __init__(
        self,
        node_id: str,
        store: InMemoryJobStore,
        coordinator: LeaseCoordinator,
        exec_queue: PriorityExecutionQueue,
        lookahead_ms: int = 30_000,
        clock_ms: Optional[Callable[[], int]] = None,
    ) -> None:
        self.node_id = node_id
        self.store = store
        self.coordinator = coordinator
        self.exec_queue = exec_queue
        self.lookahead_ms = lookahead_ms
        self._clock_ms = clock_ms or (lambda: int(time.monotonic() * 1000))
        self._lock = threading.Lock()
        # Heap items: (next_run_at_ms, priority_value, execution_id, partition_id, partition_token)
        self._heap: List[Tuple[int, int, str, int, int]] = []
        self._seen_in_heap: Set[str] = set()
        self.owned_partitions: Dict[int, int] = {}

    def tick(self) -> Tuple[int, int, int]:
        """Run one deterministic scheduler cycle: (reaped, prefetched, dispatched)."""
        self.owned_partitions = self.coordinator.acquire_or_renew_partitions(self.node_id)
        if not self.owned_partitions:
            return 0, 0, 0

        reaped = self.store.reap_expired_leases(self.owned_partitions.keys())
        prefetched = self._prefetch_locked()
        dispatched = self._dispatch_due_locked()
        return reaped, prefetched, dispatched

    def _prefetch_locked(self) -> int:
        now = self._clock_ms()
        due_list = self.store.prefetch_due_executions(
            self.owned_partitions.keys(), horizon_ms=now + self.lookahead_ms
        )
        added = 0
        with self._lock:
            for item in due_list:
                if item.execution_id not in self._seen_in_heap:
                    part_token = self.owned_partitions[item.partition_id]
                    heapq.heappush(
                        self._heap,
                        (
                            item.next_run_at_ms,
                            item.priority.value,
                            item.execution_id,
                            item.partition_id,
                            part_token,
                        ),
                    )
                    self._seen_in_heap.add(item.execution_id)
                    added += 1
        return added

    def _dispatch_due_locked(self) -> int:
        now = self._clock_ms()
        dispatched = 0
        with self._lock:
            while self._heap and self._heap[0][0] <= now:
                _, _, exec_id, pid, part_token = heapq.heappop(self._heap)
                self._seen_in_heap.discard(exec_id)
                # Fence scheduler dispatch against partition lease loss
                if not self.coordinator.verify_partition_owner(pid, self.node_id, part_token):
                    continue
                exec_rec = self.store.get_execution(exec_id)
                if exec_rec and exec_rec.status == JobStatus.QUEUED:
                    self.exec_queue.publish(exec_rec)
                    dispatched += 1
        return dispatched


JobHandler = Callable[[JobDefinition, JobExecution], Any]


class WorkerNode:
    """Stateless worker executing dispatched jobs with bounded concurrency & fencing checks."""

    def __init__(
        self,
        worker_id: str,
        store: InMemoryJobStore,
        exec_queue: PriorityExecutionQueue,
        handlers: Dict[str, JobHandler],
        max_concurrency: int = 8,
    ) -> None:
        self.worker_id = worker_id
        self.store = store
        self.exec_queue = exec_queue
        self.handlers = handlers
        self._semaphore = threading.BoundedSemaphore(max_concurrency)

    def process_one(self, timeout_s: float = 0.02) -> bool:
        """Pull one execution from queue and run it synchronously (respecting semaphore)."""
        exec_id = self.exec_queue.poll(timeout_s=timeout_s)
        if exec_id is None:
            return False

        with self._semaphore:
            claimed = self.store.claim_execution(exec_id, self.worker_id)
            if claimed is None:
                return False  # Cancelled or already claimed

            job = self.store.get_job(claimed.job_id)
            if job is None:
                return False

            handler = self.handlers.get(job.handler_name)
            if handler is None:
                self.store.commit_failure(
                    claimed.execution_id,
                    self.worker_id,
                    claimed.fencing_token,
                    f"Unknown handler '{job.handler_name}'",
                    permanent=True,
                )
                return True

            try:
                handler(job, claimed)
                self.store.commit_success(
                    claimed.execution_id, self.worker_id, claimed.fencing_token
                )
            except PermanentJobError as exc:
                self.store.commit_failure(
                    claimed.execution_id,
                    self.worker_id,
                    claimed.fencing_token,
                    str(exc),
                    permanent=True,
                )
            except StaleFencingTokenError:
                # Lost lease (e.g., after GC pause); abort cleanly without corrupting state
                return False
            except Exception as exc:
                try:
                    self.store.commit_failure(
                        claimed.execution_id,
                        self.worker_id,
                        claimed.fencing_token,
                        str(exc),
                        permanent=False,
                    )
                except StaleFencingTokenError:
                    return False
            return True


# ---------------------------------------------------------------------------
# 9. Facade (External API Entry Point)
# ---------------------------------------------------------------------------

class DistributedSchedulerService:
    """Facade combining submission idempotency, cancellation, and DLQ replay."""

    def __init__(self, store: InMemoryJobStore) -> None:
        self.store = store

    def submit_job(
        self,
        tenant_id: str,
        idempotency_key: str,
        handler_name: str,
        payload: Dict[str, Any],
        schedule: ScheduleStrategy,
        retry_policy: Optional[RetryPolicy] = None,
        priority: Priority = Priority.DEFAULT,
        lease_ttl_ms: int = 30_000,
    ) -> Tuple[JobDefinition, JobExecution, bool]:
        job = JobDefinition(
            job_id=f"job_{uuid.uuid4().hex[:12]}",
            tenant_id=tenant_id,
            idempotency_key=idempotency_key,
            handler_name=handler_name,
            payload=payload,
            schedule=schedule,
            retry_policy=retry_policy or RetryPolicy(),
            priority=priority,
            lease_ttl_ms=lease_ttl_ms,
        )
        return self.store.submit_job(job)

    def cancel_job(self, job_id: str) -> int:
        return self.store.cancel_job(job_id)

    def replay_dlq(self, execution_id: str) -> JobExecution:
        return self.store.replay_dlq(execution_id)


# ---------------------------------------------------------------------------
# 10. Comprehensive Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    clock = SimulatedClock(1_700_000_000_000)
    coordinator = LeaseCoordinator(num_partitions=16, lease_ttl_ms=15_000, clock_ms=clock)
    store = InMemoryJobStore(num_partitions=16, clock_ms=clock)
    exec_queue = PriorityExecutionQueue()
    service = DistributedSchedulerService(store)

    executed_events: List[Tuple[str, str, int]] = []
    flaky_attempts: Dict[str, int] = {}
    events_lock = threading.Lock()

    def email_handler(job: JobDefinition, exec_rec: JobExecution) -> None:
        with events_lock:
            executed_events.append((job.job_id, exec_rec.execution_id, exec_rec.attempt))

    def flaky_handler(job: JobDefinition, exec_rec: JobExecution) -> None:
        key = job.job_id
        flaky_attempts[key] = flaky_attempts.get(key, 0) + 1
        if flaky_attempts[key] <= 2:
            raise RuntimeError("Downstream 503 Service Unavailable")
        with events_lock:
            executed_events.append((job.job_id, exec_rec.execution_id, exec_rec.attempt))

    def permanent_fail_handler(job: JobDefinition, exec_rec: JobExecution) -> None:
        raise PermanentJobError("Invalid recipient schema (400)")

    handlers: Dict[str, JobHandler] = {
        "send_email": email_handler,
        "flaky_webhook": flaky_handler,
        "bad_payload": permanent_fail_handler,
    }

    sched1 = SchedulerNode("sched-1", store, coordinator, exec_queue, lookahead_ms=5_000, clock_ms=clock)
    sched2 = SchedulerNode("sched-2", store, coordinator, exec_queue, lookahead_ms=5_000, clock_ms=clock)
    worker1 = WorkerNode("worker-1", store, exec_queue, handlers, max_concurrency=4)
    worker2 = WorkerNode("worker-2", store, exec_queue, handlers, max_concurrency=4)

    # 1. Multi-Scheduler Partition Coordination (graceful rebalance -> disjoint ownership)
    sched1.tick()
    sched2.tick()
    # Second heartbeat round lets sched1 release reassigned partitions and sched2 claim them
    sched1.tick()
    sched2.tick()
    p1 = set(sched1.owned_partitions.keys())
    p2 = set(sched2.owned_partitions.keys())
    assert p1 and p2
    assert p1.isdisjoint(p2), "Partitions must never overlap across live schedulers"
    assert len(p1 | p2) == 16

    # 2. Idempotent Job Submission
    j1, e1, created1 = service.submit_job(
        tenant_id="acme",
        idempotency_key="invoice-1001",
        handler_name="send_email",
        payload={"to": "a@acme.com"},
        schedule=OneTimeSchedule(run_at_ms=clock() + 1_000),
    )
    j1_dup, e1_dup, created2 = service.submit_job(
        tenant_id="acme",
        idempotency_key="invoice-1001",
        handler_name="send_email",
        payload={"to": "a@acme.com"},
        schedule=OneTimeSchedule(run_at_ms=clock() + 1_000),
    )
    assert created1 is True and created2 is False
    assert j1.job_id == j1_dup.job_id and e1.execution_id == e1_dup.execution_id

    # Advance 1s -> both schedulers tick, exactly one dispatches it
    clock.advance(1_000)
    sched1.tick()
    sched2.tick()
    assert exec_queue.size() == 1
    assert worker1.process_one() is True
    assert store.get_execution(e1.execution_id).status == JobStatus.SUCCEEDED

    # 3. Exponential Backoff + Full Jitter & Eventually Succeeding Flaky Job
    rng = random.Random(42)
    backoff = ExponentialJitterBackoff(base_delay_ms=1_000, max_delay_ms=8_000, rng=rng)
    flaky_job, flaky_exec, _ = service.submit_job(
        tenant_id="acme",
        idempotency_key="webhook-200",
        handler_name="flaky_webhook",
        payload={"url": "https://example.test/hook"},
        schedule=OneTimeSchedule(run_at_ms=clock()),
        retry_policy=RetryPolicy(max_retries=3, backoff=backoff),
    )
    # Attempt 1 -> fail, Attempt 2 -> fail, Attempt 3 -> succeed
    for expected_attempt in (1, 2, 3):
        sched1.tick()
        sched2.tick()
        assert worker1.process_one() is True
        rec = store.get_execution(flaky_exec.execution_id)
        if expected_attempt < 3:
            assert rec.status == JobStatus.SCHEDULED
            assert rec.attempt == expected_attempt + 1
            clock.advance(10_000)  # Jump past jittered backoff window
        else:
            assert rec.status == JobStatus.SUCCEEDED
            assert rec.attempt == 3

    # 4. Permanent Failure -> Straight to DLQ -> Operator Replay
    bad_job, bad_exec, _ = service.submit_job(
        tenant_id="acme",
        idempotency_key="bad-300",
        handler_name="bad_payload",
        payload={},
        schedule=OneTimeSchedule(run_at_ms=clock()),
        retry_policy=RetryPolicy(max_retries=5),
    )
    sched1.tick()
    sched2.tick()
    worker2.process_one()
    assert store.get_execution(bad_exec.execution_id).status == JobStatus.DEAD_LETTERED
    assert len(store.dlq_entries()) == 1

    replayed = service.replay_dlq(bad_exec.execution_id)
    assert replayed.status == JobStatus.SCHEDULED and replayed.attempt == 1
    assert len(store.dlq_entries()) == 0
    # Drain the replayed job cleanly so queue is empty for the next test
    sched1.tick()
    sched2.tick()
    assert worker2.process_one() is True
    assert store.get_execution(bad_exec.execution_id).status == JobStatus.DEAD_LETTERED

    # 5. Zombie Worker Protection via Monotonic Fencing Tokens + Lease Reaper
    zombie_job, zombie_exec, _ = service.submit_job(
        tenant_id="acme",
        idempotency_key="zombie-400",
        handler_name="send_email",
        payload={},
        schedule=OneTimeSchedule(run_at_ms=clock()),
        retry_policy=RetryPolicy(max_retries=2, backoff=FixedBackoff(0)),
        lease_ttl_ms=5_000,
    )
    sched1.tick()
    sched2.tick()
    exec_id = exec_queue.poll()
    claimed_by_zombie = store.claim_execution(exec_id, "zombie-worker")
    assert claimed_by_zombie is not None and claimed_by_zombie.fencing_token == 1

    # Valid heartbeat extends lease before expiry
    clock.advance(2_000)
    assert store.renew_heartbeat(exec_id, "zombie-worker", fencing_token=1) is True

    # Zombie freezes for 6s -> lease expires -> reaper resets to SCHEDULED
    clock.advance(6_000)
    sched1.tick()
    sched2.tick()
    reaped_rec = store.get_execution(zombie_exec.execution_id)
    assert reaped_rec.status in {JobStatus.SCHEDULED, JobStatus.QUEUED}
    assert reaped_rec.attempt == 2

    # Healthy worker-2 claims with fencing_token=2 and succeeds
    assert worker2.process_one() is True
    final_rec = store.get_execution(zombie_exec.execution_id)
    assert final_rec.status == JobStatus.SUCCEEDED and final_rec.fencing_token == 2

    # Zombie wakes up from GC pause and tries to commit with token=1 -> MUST BE REJECTED!
    stale_rejected = False
    try:
        store.commit_success(zombie_exec.execution_id, "zombie-worker", fencing_token=1)
    except StaleFencingTokenError:
        stale_rejected = True
    assert stale_rejected, "Stale fencing token must be rejected"

    # 6. Recurring Interval Job Schedules Next Execution Idempotently
    rec_job, rec_exec1, _ = service.submit_job(
        tenant_id="acme",
        idempotency_key="heartbeat-500",
        handler_name="send_email",
        payload={},
        schedule=IntervalSchedule(interval_ms=10_000, start_at_ms=clock()),
    )
    sched1.tick()
    sched2.tick()
    assert worker1.process_one() is True
    execs = store.list_executions(rec_job.job_id)
    assert len(execs) == 2
    assert execs[0].status == JobStatus.SUCCEEDED
    assert execs[1].status == JobStatus.SCHEDULED
    assert execs[1].scheduled_at_ms == execs[0].scheduled_at_ms + 10_000

    # Cancel recurring job -> cancels pending second execution
    cancelled_count = service.cancel_job(rec_job.job_id)
    assert cancelled_count == 1
    assert store.get_execution(execs[1].execution_id).status == JobStatus.CANCELLED

    # 7. Cron Schedule Sanity Check (`*/5 *`)
    cron = SimpleCronSchedule("*/5 *")
    first_cron = cron.initial_run_at(clock())
    assert (first_cron // 60_000) % 5 == 0 and first_cron >= clock()

    # 8. Concurrent Worker Pool Stress Test (50 Priority Jobs, 4 Concurrent Workers)
    stress_job_ids: List[str] = []
    for i in range(50):
        prio = Priority.HIGH if i % 5 == 0 else Priority.DEFAULT
        j, _, _ = service.submit_job(
            tenant_id="loadtest",
            idempotency_key=f"stress-{i}",
            handler_name="send_email",
            payload={"idx": i},
            schedule=OneTimeSchedule(run_at_ms=clock()),
            priority=prio,
        )
        stress_job_ids.append(j.job_id)

    sched1.tick()
    sched2.tick()
    assert exec_queue.size() == 50

    workers = [WorkerNode(f"pool-{w}", store, exec_queue, handlers, max_concurrency=4) for w in range(4)]

    def drain_worker(w: WorkerNode) -> None:
        while w.process_one(timeout_s=0.01):
            pass

    threads = [threading.Thread(target=drain_worker, args=(w,)) for w in workers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for jid in stress_job_ids:
        ex = store.list_executions(jid)
        assert len(ex) == 1 and ex[0].status == JobStatus.SUCCEEDED

    print(
        "All Distributed Job Scheduler LLD tests passed "
        "(Partition Coordination, Idempotency, Exponential Backoff+Jitter, "
        "DLQ+Replay, Fencing Tokens/Zombie Rejection, Recurring Interval+Cron, "
        "50-Job Multi-Worker Drain)."
    )


if __name__ == "__main__":
    run_tests()
