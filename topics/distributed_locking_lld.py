"""Low-Level Design (LLD) reference implementation for a Distributed Locking System
with Leases, Session Multiplexing, Herd-Free Waiters, and Monotonic Fencing Tokens.

Demonstrates:
- `ClockSource` abstraction (`SystemMonotonicClock`, `SimulatedMonotonicClock`) using
  monotonic time rather than wall-clock time to remain immune to NTP steps.
- `LockPartition` (simulating a single Raft consensus shard):
  - Monotonic `fencing_token` generation backed by `(term, log_index)` monotonic progression
  - Session KeepAlive multiplexing (`ClientSession` owns N `held_keys` under 1 heartbeat)
  - Reentrant locking via `(session_id, owner_token)` + `reentrant_count`
  - `EXCLUSIVE` and `SHARED` lock modes with FIFO writer-starvation prevention
  - Herd-free `WaitQueue` waking only the next eligible waiter(s) via per-waiter `threading.Event`
  - Safe lease expiration reaper & stale-release protection (`fencing_token` verification)
- `ShardedLockService`: consistent deterministic routing (`blake2b`) across `N` Raft partitions,
  plus simulated leader failover verifying token monotonicity across terms.
- `FencedResourceStorage`: downstream storage server enforcing atomic
  `fencing_token >= last_accepted_token` checks and rejecting zombie writes with
  `StaleFencingTokenError`.
- `LockClient`: high-level client SDK with session multiplexing, local lease validity
  `safety_margin_ms`, and optional background KeepAlive renewal thread.
"""

from __future__ import annotations

import hashlib
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Deque, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Errors & Monotonic Clock Abstraction
# ---------------------------------------------------------------------------

class LockServiceError(Exception):
    """Base exception for distributed locking operations."""


class SessionExpiredError(LockServiceError):
    """Raised when operating with an unknown or expired client session."""


class LockOwnershipError(LockServiceError):
    """Raised when releasing a lock not owned by the caller or with a mismatched token."""


class StaleFencingTokenError(LockServiceError):
    """Raised by downstream storage when a zombie client presents an outdated token."""


class TooManyWaitersError(LockServiceError):
    """Raised when a hot lock's wait queue exceeds its bounded capacity."""


class ClockSource(ABC):
    """Monotonic clock interface (immune to wall-clock NTP backward/forward jumps)."""

    @abstractmethod
    def now_ms(self) -> int:
        """Return current monotonic timestamp in milliseconds."""


class SystemMonotonicClock(ClockSource):
    """Production clock backed by OS monotonic clock (`time.monotonic_ns`)."""

    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000


class SimulatedMonotonicClock(ClockSource):
    """Thread-safe deterministic monotonic clock for testing without sleeps."""

    def __init__(self, initial_ms: int = 10_000) -> None:
        self._lock = threading.Lock()
        self._now_ms = initial_ms

    def now_ms(self) -> int:
        with self._lock:
            return self._now_ms

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("Monotonic clock cannot move backward")
        with self._lock:
            self._now_ms += delta_ms
            return self._now_ms


# ---------------------------------------------------------------------------
# 2. Domain Models
# ---------------------------------------------------------------------------

class LockMode(Enum):
    EXCLUSIVE = "EXCLUSIVE"
    SHARED = "SHARED"


@dataclass
class ClientSession:
    """Multiplexes many held locks onto a single KeepAlive lease."""

    session_id: str
    client_id: str
    ttl_ms: int
    expires_at_mono_ms: int
    held_keys: Set[str] = field(default_factory=set)


@dataclass
class HolderState:
    """Tracks one active lock holder (supports reentrancy per owner_token)."""

    session_id: str
    owner_token: str
    fencing_token: int
    reentrant_count: int
    acquired_at_mono_ms: int


@dataclass
class AcquireResult:
    """Response returned from an acquire attempt."""

    acquired: bool
    lock_key: str
    session_id: str
    owner_token: str
    fencing_token: Optional[int]
    expires_at_mono_ms: Optional[int]
    mode: LockMode
    reentrant_count: int = 0
    partition_id: int = 0


@dataclass
class ReleaseResult:
    """Response returned from a release call."""

    released: bool
    remaining_reentrant_count: int


@dataclass
class Waiter:
    """Queued waiter with its own Event so releases wake only eligible waiter(s)."""

    waiter_id: str
    session_id: str
    owner_token: str
    mode: LockMode
    reentrant: bool
    event: threading.Event = field(default_factory=threading.Event)
    result: Optional[AcquireResult] = None
    cancelled: bool = False
    error: Optional[Exception] = None


@dataclass
class LockEntry:
    """State of a single lock key inside a LockPartition."""

    lock_key: str
    mode: Optional[LockMode] = None
    last_fencing_token: int = 0
    holders: Dict[Tuple[str, str], HolderState] = field(default_factory=dict)
    wait_queue: Deque[Waiter] = field(default_factory=deque)

    def has_waiting_writer(self) -> bool:
        return any(
            not w.cancelled and w.mode == LockMode.EXCLUSIVE
            for w in self.wait_queue
        )

    def is_idle(self) -> bool:
        return not self.holders and not any(not w.cancelled for w in self.wait_queue)


# ---------------------------------------------------------------------------
# 3. LockPartition (Simulates One Raft Consensus Group)
# ---------------------------------------------------------------------------

class LockPartition:
    """Thread-safe state machine for a single sharded Raft lock partition.

    Invariants:
    1. `fencing_token` is strictly monotonically increasing per partition (backed by
       simulated Raft `_log_index`), never reset even across leader failovers.
    2. All mutations acquire `self._mutex` (modeling committed Raft log application).
    3. Expired sessions are reaped atomically, freeing all held locks and waking
       only the next eligible FIFO waiter(s) (no thundering herd).
    """

    def __init__(
        self,
        partition_id: int,
        clock: ClockSource,
        max_waiters_per_key: int = 1024,
        min_ttl_ms: int = 500,
        max_ttl_ms: int = 300_000,
    ) -> None:
        self.partition_id = partition_id
        self._clock = clock
        self._max_waiters_per_key = max_waiters_per_key
        self._min_ttl_ms = min_ttl_ms
        self._max_ttl_ms = max_ttl_ms

        self._mutex = threading.RLock()
        self._term: int = 1
        self._log_index: int = 0
        self._sessions: Dict[str, ClientSession] = {}
        self._locks: Dict[str, LockEntry] = {}

    def _next_fencing_token(self) -> int:
        self._log_index += 1
        return self._log_index

    def _validate_ttl(self, ttl_ms: int) -> None:
        if not (self._min_ttl_ms <= ttl_ms <= self._max_ttl_ms):
            raise ValueError(
                f"ttl_ms={ttl_ms} must be within [{self._min_ttl_ms}, {self._max_ttl_ms}]"
            )

    def simulate_leader_failover(self) -> int:
        """Advance Raft term while preserving monotonic _log_index."""
        with self._mutex:
            self._term += 1
            # Raft noop entry on new leader election advances log_index monotonically
            self._log_index += 1
            return self._term

    # --- Session Lifecycle (KeepAlive Multiplexing) ---

    def create_session(self, client_id: str, ttl_ms: int = 10_000) -> ClientSession:
        self._validate_ttl(ttl_ms)
        with self._mutex:
            now = self._clock.now_ms()
            self._reap_expired_locked(now)
            self._log_index += 1
            session_id = f"sess-p{self.partition_id}-{uuid.uuid4().hex[:10]}"
            session = ClientSession(
                session_id=session_id,
                client_id=client_id,
                ttl_ms=ttl_ms,
                expires_at_mono_ms=now + ttl_ms,
            )
            self._sessions[session_id] = session
            return session

    def renew_session(self, session_id: str) -> ClientSession:
        with self._mutex:
            now = self._clock.now_ms()
            self._reap_expired_locked(now)
            session = self._sessions.get(session_id)
            if session is None:
                raise SessionExpiredError(f"Session {session_id} expired or unknown")
            session.expires_at_mono_ms = now + session.ttl_ms
            return session

    def revoke_session(self, session_id: str) -> int:
        """Explicitly revoke a session and release all multiplexed locks."""
        with self._mutex:
            now = self._clock.now_ms()
            return self._revoke_session_locked(session_id, now)

    def _revoke_session_locked(self, session_id: str, now_ms: int) -> int:
        session = self._sessions.pop(session_id, None)
        if session is None:
            return 0

        released_locks = 0
        for lock_key in list(session.held_keys):
            entry = self._locks.get(lock_key)
            if entry is None:
                continue
            keys_to_remove = [k for k in entry.holders if k[0] == session_id]
            for k in keys_to_remove:
                del entry.holders[k]
                released_locks += 1
            if not entry.holders:
                entry.mode = None
            self._dispatch_waiters_locked(entry, now_ms)
            if entry.is_idle():
                self._locks.pop(lock_key, None)

        # Fail any queued waiters belonging to the dead session
        for entry in list(self._locks.values()):
            for w in entry.wait_queue:
                if w.session_id == session_id and not w.cancelled:
                    w.cancelled = True
                    w.error = SessionExpiredError(f"Session {session_id} expired while waiting")
                    w.event.set()
            if entry.is_idle():
                self._locks.pop(entry.lock_key, None)

        return released_locks

    def reap_expired(self) -> int:
        """Reap all expired sessions in this partition. Returns count of expired sessions."""
        with self._mutex:
            return self._reap_expired_locked(self._clock.now_ms())

    def _reap_expired_locked(self, now_ms: int) -> int:
        expired_ids = [
            sid for sid, sess in self._sessions.items()
            if now_ms >= sess.expires_at_mono_ms
        ]
        for sid in expired_ids:
            self._revoke_session_locked(sid, now_ms)
        return len(expired_ids)

    # --- Lock Acquisition & Release ---

    def acquire(
        self,
        lock_key: str,
        session_id: str,
        owner_token: str = "default",
        mode: LockMode = LockMode.EXCLUSIVE,
        reentrant: bool = True,
        wait_timeout_ms: int = 0,
    ) -> AcquireResult:
        """Attempt to acquire `lock_key` under `session_id`.

        - If `wait_timeout_ms == 0`, acts as non-blocking `try_acquire`.
        - If `wait_timeout_ms > 0`, enqueues into the FIFO `WaitQueue` and sleeps on
          a per-waiter `threading.Event` (herd-free wakeup).
        """
        waiter: Optional[Waiter] = None

        with self._mutex:
            now = self._clock.now_ms()
            self._reap_expired_locked(now)

            session = self._sessions.get(session_id)
            if session is None:
                raise SessionExpiredError(f"Session {session_id} expired or unknown")

            entry = self._locks.get(lock_key)
            if entry is None:
                entry = LockEntry(lock_key=lock_key)
                self._locks[lock_key] = entry

            holder_key = (session_id, owner_token)
            existing = entry.holders.get(holder_key)

            # 1. Check Reentrant Fast Path
            if existing is not None:
                if entry.mode == LockMode.SHARED and mode == LockMode.EXCLUSIVE:
                    # Lock upgrades are deadlock-prone if two readers upgrade simultaneously
                    return AcquireResult(
                        acquired=False,
                        lock_key=lock_key,
                        session_id=session_id,
                        owner_token=owner_token,
                        fencing_token=None,
                        expires_at_mono_ms=None,
                        mode=mode,
                        partition_id=self.partition_id,
                    )
                if not reentrant:
                    if wait_timeout_ms <= 0:
                        return AcquireResult(
                            acquired=False,
                            lock_key=lock_key,
                            session_id=session_id,
                            owner_token=owner_token,
                            fencing_token=None,
                            expires_at_mono_ms=None,
                            mode=mode,
                            partition_id=self.partition_id,
                        )
                else:
                    existing.reentrant_count += 1
                    return AcquireResult(
                        acquired=True,
                        lock_key=lock_key,
                        session_id=session_id,
                        owner_token=owner_token,
                        fencing_token=existing.fencing_token,
                        expires_at_mono_ms=session.expires_at_mono_ms,
                        mode=entry.mode or mode,
                        reentrant_count=existing.reentrant_count,
                        partition_id=self.partition_id,
                    )

            # 2. Check Immediate Grant Eligibility (Respecting FIFO Writer Fairness)
            if self._can_grant_immediately_locked(entry, mode):
                return self._grant_lock_locked(entry, session, owner_token, mode, now)

            # 3. Non-blocking failure
            if wait_timeout_ms <= 0:
                if entry.is_idle():
                    self._locks.pop(lock_key, None)
                return AcquireResult(
                    acquired=False,
                    lock_key=lock_key,
                    session_id=session_id,
                    owner_token=owner_token,
                    fencing_token=None,
                    expires_at_mono_ms=None,
                    mode=mode,
                    partition_id=self.partition_id,
                )

            # 4. Enqueue Herd-Free Waiter
            active_waiters = sum(1 for w in entry.wait_queue if not w.cancelled)
            if active_waiters >= self._max_waiters_per_key:
                raise TooManyWaitersError(
                    f"Lock '{lock_key}' reached max waiters ({self._max_waiters_per_key})"
                )

            waiter = Waiter(
                waiter_id=uuid.uuid4().hex[:8],
                session_id=session_id,
                owner_token=owner_token,
                mode=mode,
                reentrant=reentrant,
            )
            entry.wait_queue.append(waiter)

        # Wait outside the partition mutex so other locks/releases proceed freely
        assert waiter is not None
        signaled = waiter.event.wait(timeout=wait_timeout_ms / 1000.0)

        with self._mutex:
            if waiter.error is not None:
                raise waiter.error
            if signaled and waiter.result is not None and waiter.result.acquired:
                return waiter.result

            # Timed out: cancel waiter and advance any downstream shared readers if needed
            waiter.cancelled = True
            entry = self._locks.get(lock_key)
            if entry is not None:
                self._prune_cancelled_head_locked(entry)
                self._dispatch_waiters_locked(entry, self._clock.now_ms())
                if entry.is_idle():
                    self._locks.pop(lock_key, None)

            return AcquireResult(
                acquired=False,
                lock_key=lock_key,
                session_id=session_id,
                owner_token=owner_token,
                fencing_token=None,
                expires_at_mono_ms=None,
                mode=mode,
                partition_id=self.partition_id,
            )

    def _can_grant_immediately_locked(self, entry: LockEntry, mode: LockMode) -> bool:
        self._prune_cancelled_head_locked(entry)
        if not entry.holders:
            return len(entry.wait_queue) == 0
        if mode == LockMode.SHARED and entry.mode == LockMode.SHARED:
            # Prevent writer starvation: do not jump ahead of any queued writer!
            return not entry.has_waiting_writer()
        return False

    def _grant_lock_locked(
        self,
        entry: LockEntry,
        session: ClientSession,
        owner_token: str,
        mode: LockMode,
        now_ms: int,
    ) -> AcquireResult:
        token = self._next_fencing_token()
        entry.mode = mode
        entry.last_fencing_token = max(entry.last_fencing_token, token)
        holder = HolderState(
            session_id=session.session_id,
            owner_token=owner_token,
            fencing_token=token,
            reentrant_count=1,
            acquired_at_mono_ms=now_ms,
        )
        entry.holders[(session.session_id, owner_token)] = holder
        session.held_keys.add(entry.lock_key)

        return AcquireResult(
            acquired=True,
            lock_key=entry.lock_key,
            session_id=session.session_id,
            owner_token=owner_token,
            fencing_token=token,
            expires_at_mono_ms=session.expires_at_mono_ms,
            mode=mode,
            reentrant_count=1,
            partition_id=self.partition_id,
        )

    def release(
        self,
        lock_key: str,
        session_id: str,
        owner_token: str = "default",
        fencing_token: Optional[int] = None,
    ) -> ReleaseResult:
        """Release a held lock. Verifies session, owner_token, and optional fencing_token."""
        with self._mutex:
            now = self._clock.now_ms()
            self._reap_expired_locked(now)

            session = self._sessions.get(session_id)
            if session is None:
                raise SessionExpiredError(f"Session {session_id} expired or unknown")

            entry = self._locks.get(lock_key)
            if entry is None:
                raise LockOwnershipError(f"Lock '{lock_key}' is not currently held")

            holder_key = (session_id, owner_token)
            holder = entry.holders.get(holder_key)
            if holder is None:
                raise LockOwnershipError(
                    f"Caller ({session_id}, {owner_token}) does not hold '{lock_key}'"
                )

            if fencing_token is not None and holder.fencing_token != fencing_token:
                raise LockOwnershipError(
                    f"Stale release fencing_token={fencing_token}; current={holder.fencing_token}"
                )

            holder.reentrant_count -= 1
            if holder.reentrant_count > 0:
                return ReleaseResult(
                    released=False,
                    remaining_reentrant_count=holder.reentrant_count,
                )

            del entry.holders[holder_key]
            # Keep key in session.held_keys only if another owner_token in same session holds it
            if not any(sid == session_id for sid, _ in entry.holders):
                session.held_keys.discard(lock_key)

            if not entry.holders:
                entry.mode = None

            self._dispatch_waiters_locked(entry, now)
            if entry.is_idle():
                self._locks.pop(lock_key, None)

            return ReleaseResult(released=True, remaining_reentrant_count=0)

    def _prune_cancelled_head_locked(self, entry: LockEntry) -> None:
        while entry.wait_queue and entry.wait_queue[0].cancelled:
            entry.wait_queue.popleft()

    def _dispatch_waiters_locked(self, entry: LockEntry, now_ms: int) -> None:
        """Wake only the next eligible waiter(s) in strict FIFO order."""
        while True:
            self._prune_cancelled_head_locked(entry)
            if not entry.wait_queue:
                break

            head = entry.wait_queue[0]
            sess = self._sessions.get(head.session_id)
            if sess is None or now_ms >= sess.expires_at_mono_ms:
                entry.wait_queue.popleft()
                head.cancelled = True
                head.error = SessionExpiredError(
                    f"Session {head.session_id} expired before acquiring '{entry.lock_key}'"
                )
                head.event.set()
                continue

            if not entry.holders:
                entry.wait_queue.popleft()
                res = self._grant_lock_locked(entry, sess, head.owner_token, head.mode, now_ms)
                head.result = res
                head.event.set()
                if head.mode == LockMode.EXCLUSIVE:
                    # Strictly wake only this single exclusive owner!
                    break
                # If head was SHARED, loop to also wake contiguous SHARED waiters behind it
                continue

            if entry.mode == LockMode.SHARED and head.mode == LockMode.SHARED:
                entry.wait_queue.popleft()
                res = self._grant_lock_locked(entry, sess, head.owner_token, head.mode, now_ms)
                head.result = res
                head.event.set()
                continue

            # Lock is EXCLUSIVE or head waiter is EXCLUSIVE while readers are still active
            break

    # --- Introspection Helpers ---

    def inspect_lock(self, lock_key: str) -> Optional[LockEntry]:
        with self._mutex:
            self._reap_expired_locked(self._clock.now_ms())
            return self._locks.get(lock_key)


# ---------------------------------------------------------------------------
# 4. ShardedLockService (Multi-Raft Router)
# ---------------------------------------------------------------------------

class ShardedLockService:
    """Routes lock keys deterministically across `num_partitions` Raft LockPartitions."""

    def __init__(
        self,
        num_partitions: int = 8,
        clock: Optional[ClockSource] = None,
        max_waiters_per_key: int = 1024,
    ) -> None:
        if num_partitions <= 0:
            raise ValueError("num_partitions must be positive")
        self.clock: ClockSource = clock or SystemMonotonicClock()
        self.num_partitions = num_partitions
        self._partitions: List[LockPartition] = [
            LockPartition(
                partition_id=i,
                clock=self.clock,
                max_waiters_per_key=max_waiters_per_key,
            )
            for i in range(num_partitions)
        ]

    def partition_id_for(self, lock_key: str) -> int:
        digest = hashlib.blake2b(lock_key.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, byteorder="big", signed=False) % self.num_partitions

    def partition_for(self, lock_key: str) -> LockPartition:
        return self._partitions[self.partition_id_for(lock_key)]

    def get_partition(self, partition_id: int) -> LockPartition:
        return self._partitions[partition_id]

    def create_session_for_key(
        self, lock_key: str, client_id: str, ttl_ms: int = 10_000
    ) -> ClientSession:
        return self.partition_for(lock_key).create_session(client_id=client_id, ttl_ms=ttl_ms)

    def renew_session(self, partition_id: int, session_id: str) -> ClientSession:
        return self._partitions[partition_id].renew_session(session_id)

    def acquire(
        self,
        lock_key: str,
        session_id: str,
        owner_token: str = "default",
        mode: LockMode = LockMode.EXCLUSIVE,
        reentrant: bool = True,
        wait_timeout_ms: int = 0,
    ) -> AcquireResult:
        return self.partition_for(lock_key).acquire(
            lock_key=lock_key,
            session_id=session_id,
            owner_token=owner_token,
            mode=mode,
            reentrant=reentrant,
            wait_timeout_ms=wait_timeout_ms,
        )

    def release(
        self,
        lock_key: str,
        session_id: str,
        owner_token: str = "default",
        fencing_token: Optional[int] = None,
    ) -> ReleaseResult:
        return self.partition_for(lock_key).release(
            lock_key=lock_key,
            session_id=session_id,
            owner_token=owner_token,
            fencing_token=fencing_token,
        )

    def reap_all(self) -> int:
        return sum(p.reap_expired() for p in self._partitions)


# ---------------------------------------------------------------------------
# 5. Downstream Fenced Storage (Prevents Zombie Writer Corruption)
# ---------------------------------------------------------------------------

@dataclass
class ResourceRecord:
    resource_id: str
    value: object
    last_accepted_token: int
    version: int = 1


class FencedResourceStorage:
    """Simulated downstream DB/storage service that enforces fencing tokens.

    Persists `last_accepted_token` atomically alongside `value` so that delayed
    writes from zombie lock holders (`token < last_accepted_token`) are rejected.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: Dict[str, ResourceRecord] = {}
        self._fences: Dict[str, int] = {}

    def fence(self, resource_id: str, fencing_token: int) -> int:
        """Advance the high-water fencing barrier before reading/writing."""
        if fencing_token <= 0:
            raise ValueError("fencing_token must be positive")
        with self._lock:
            current = self._fences.get(resource_id, 0)
            if fencing_token < current:
                raise StaleFencingTokenError(
                    f"Resource '{resource_id}' rejected stale fence token={fencing_token} "
                    f"(last_accepted={current})"
                )
            self._fences[resource_id] = fencing_token
            return fencing_token

    def write(self, resource_id: str, value: object, fencing_token: int) -> ResourceRecord:
        """Atomically verify `fencing_token >= last_accepted_token` and apply mutation."""
        if fencing_token <= 0:
            raise ValueError("fencing_token must be positive")
        with self._lock:
            current_fence = self._fences.get(resource_id, 0)
            if fencing_token < current_fence:
                raise StaleFencingTokenError(
                    f"Resource '{resource_id}' rejected zombie write with token={fencing_token} "
                    f"(last_accepted={current_fence})"
                )
            self._fences[resource_id] = fencing_token
            existing = self._records.get(resource_id)
            next_version = 1 if existing is None else existing.version + 1
            rec = ResourceRecord(
                resource_id=resource_id,
                value=value,
                last_accepted_token=fencing_token,
                version=next_version,
            )
            self._records[resource_id] = rec
            return rec

    def read(
        self, resource_id: str, fencing_token: Optional[int] = None
    ) -> Optional[ResourceRecord]:
        """Read resource, optionally enforcing & advancing the fencing barrier first."""
        with self._lock:
            if fencing_token is not None:
                current_fence = self._fences.get(resource_id, 0)
                if fencing_token < current_fence:
                    raise StaleFencingTokenError(
                        f"Resource '{resource_id}' rejected stale read token={fencing_token} "
                        f"(last_accepted={current_fence})"
                    )
                self._fences[resource_id] = fencing_token
            rec = self._records.get(resource_id)
            if rec is None:
                return None
            return ResourceRecord(
                resource_id=rec.resource_id,
                value=rec.value,
                last_accepted_token=rec.last_accepted_token,
                version=rec.version,
            )


# ---------------------------------------------------------------------------
# 6. High-Level LockClient SDK (Session Multiplexing + Safety Margin)
# ---------------------------------------------------------------------------

@dataclass
class HeldLock:
    lock_key: str
    partition_id: int
    session_id: str
    owner_token: str
    fencing_token: int
    expires_at_mono_ms: int
    mode: LockMode


class LockClient:
    """Client SDK managing multiplexed per-partition sessions, safety margins,
    and optional background KeepAlive auto-renewal.
    """

    def __init__(
        self,
        client_id: str,
        service: ShardedLockService,
        ttl_ms: int = 10_000,
        safety_margin_ms: int = 2_000,
        on_lease_lost: Optional[Callable[[int, str], None]] = None,
    ) -> None:
        if safety_margin_ms >= ttl_ms:
            raise ValueError("safety_margin_ms must be strictly less than ttl_ms")
        self.client_id = client_id
        self._service = service
        self._ttl_ms = ttl_ms
        self._safety_margin_ms = safety_margin_ms
        self._on_lease_lost = on_lease_lost

        self._lock = threading.Lock()
        # One multiplexed session per Raft partition
        self._sessions: Dict[int, ClientSession] = {}
        self._stop_event = threading.Event()
        self._renew_thread: Optional[threading.Thread] = None

    def _get_or_create_session(self, partition_id: int) -> ClientSession:
        with self._lock:
            sess = self._sessions.get(partition_id)
            if sess is not None and self._service.clock.now_ms() < sess.expires_at_mono_ms:
                return sess
            sess = self._service.get_partition(partition_id).create_session(
                client_id=self.client_id, ttl_ms=self._ttl_ms
            )
            self._sessions[partition_id] = sess
            return sess

    def acquire(
        self,
        lock_key: str,
        owner_token: Optional[str] = None,
        mode: LockMode = LockMode.EXCLUSIVE,
        reentrant: bool = True,
        wait_timeout_ms: int = 0,
    ) -> Optional[HeldLock]:
        pid = self._service.partition_id_for(lock_key)
        tok = owner_token or f"tid-{threading.get_ident()}"
        for attempt in range(2):
            sess = self._get_or_create_session(pid)
            try:
                res = self._service.acquire(
                    lock_key=lock_key,
                    session_id=sess.session_id,
                    owner_token=tok,
                    mode=mode,
                    reentrant=reentrant,
                    wait_timeout_ms=wait_timeout_ms,
                )
            except SessionExpiredError:
                with self._lock:
                    self._sessions.pop(pid, None)
                if attempt == 0:
                    continue
                raise

            if not res.acquired or res.fencing_token is None or res.expires_at_mono_ms is None:
                return None

            return HeldLock(
                lock_key=lock_key,
                partition_id=pid,
                session_id=res.session_id,
                owner_token=tok,
                fencing_token=res.fencing_token,
                expires_at_mono_ms=res.expires_at_mono_ms,
                mode=res.mode,
            )
        return None

    def renew_all(self) -> int:
        """Renew all active multiplexed sessions. Returns count of renewed sessions."""
        with self._lock:
            items = list(self._sessions.items())

        renewed = 0
        for pid, sess in items:
            try:
                updated = self._service.renew_session(pid, sess.session_id)
                with self._lock:
                    self._sessions[pid] = updated
                renewed += 1
            except SessionExpiredError:
                with self._lock:
                    self._sessions.pop(pid, None)
                if self._on_lease_lost is not None:
                    self._on_lease_lost(pid, sess.session_id)
        return renewed

    def is_locally_valid(self, held: HeldLock) -> bool:
        """Fail-fast check using latest session deadline minus client safety margin."""
        with self._lock:
            sess = self._sessions.get(held.partition_id)
            deadline = sess.expires_at_mono_ms if sess and sess.session_id == held.session_id else held.expires_at_mono_ms
        return self._service.clock.now_ms() < (deadline - self._safety_margin_ms)

    def release(self, held: HeldLock) -> ReleaseResult:
        return self._service.release(
            lock_key=held.lock_key,
            session_id=held.session_id,
            owner_token=held.owner_token,
            fencing_token=held.fencing_token,
        )

    def start_auto_renew(self, interval_s: float = 0.05) -> None:
        if self._renew_thread is not None and self._renew_thread.is_alive():
            return
        self._stop_event.clear()

        def _loop() -> None:
            while not self._stop_event.wait(interval_s):
                self.renew_all()

        self._renew_thread = threading.Thread(target=_loop, daemon=True)
        self._renew_thread.start()

    def stop_auto_renew(self) -> None:
        self._stop_event.set()
        if self._renew_thread is not None:
            self._renew_thread.join(timeout=1.0)


# ---------------------------------------------------------------------------
# 7. Comprehensive Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    # ------------------------------------------------------------------
    # Test 1: Basic Mutual Exclusion, Reentrancy, and Safe Release
    # ------------------------------------------------------------------
    clock = SimulatedMonotonicClock(100_000)
    service = ShardedLockService(num_partitions=8, clock=clock)
    storage = FencedResourceStorage()

    client_a = LockClient("svc-a", service, ttl_ms=10_000, safety_margin_ms=2_000)
    client_b = LockClient("svc-b", service, ttl_ms=10_000, safety_margin_ms=2_000)

    lock1 = client_a.acquire("acct-100", owner_token="worker-1")
    assert lock1 is not None and lock1.fencing_token >= 1

    # Different client cannot acquire while locked
    assert client_b.acquire("acct-100", owner_token="worker-2") is None

    # Reentrant acquire by same (session_id, owner_token) succeeds with SAME token
    lock1_re = client_a.acquire("acct-100", owner_token="worker-1", reentrant=True)
    assert lock1_re is not None and lock1_re.fencing_token == lock1.fencing_token

    # Releasing once keeps lock held (remaining_reentrant_count == 1)
    rel1 = client_a.release(lock1_re)
    assert rel1.released is False and rel1.remaining_reentrant_count == 1
    assert client_b.acquire("acct-100", owner_token="worker-2") is None

    # Second release frees the lock
    rel2 = client_a.release(lock1)
    assert rel2.released is True and rel2.remaining_reentrant_count == 0
    lock2 = client_b.acquire("acct-100", owner_token="worker-2")
    assert lock2 is not None and lock2.fencing_token > lock1.fencing_token
    client_b.release(lock2)

    # ------------------------------------------------------------------
    # Test 2: Zombie Writer (GC Pause) + Fencing Token Rejection
    # ------------------------------------------------------------------
    zombie_lock = client_a.acquire("ledger-42", owner_token="tx-1")
    assert zombie_lock is not None
    # Client A passes local check at t = 100s
    assert client_a.is_locally_valid(zombie_lock) is True

    # Client A enters a 12-second GC pause (TTL = 10s)!
    clock.advance(8_500)
    # Local safety margin (2s before 10s expiry) detects danger early
    assert client_a.is_locally_valid(zombie_lock) is False

    clock.advance(2_000)  # Total +10.5s -> session expired on server!
    healthy_lock = client_b.acquire("ledger-42", owner_token="tx-2")
    assert healthy_lock is not None
    assert healthy_lock.fencing_token > zombie_lock.fencing_token

    # Client B performs multiple writes using its valid fencing token
    rec1 = storage.write("ledger-42", {"balance": 500}, healthy_lock.fencing_token)
    rec2 = storage.write("ledger-42", {"balance": 450}, healthy_lock.fencing_token)
    assert rec1.version == 1 and rec2.version == 2 and rec2.value == {"balance": 450}

    # Zombie Client A wakes up from GC pause and tries to write with stale token!
    stale_blocked = False
    try:
        storage.write("ledger-42", {"balance": 999999}, zombie_lock.fencing_token)
    except StaleFencingTokenError:
        stale_blocked = True
    assert stale_blocked, "Storage MUST reject zombie write with stale fencing token"
    assert storage.read("ledger-42").value == {"balance": 450}

    # Zombie Client A's delayed Release() must NOT release Client B's lock!
    stale_release_blocked = False
    try:
        client_a.release(zombie_lock)
    except SessionExpiredError:
        stale_release_blocked = True
    assert stale_release_blocked
    assert service.partition_for("ledger-42").inspect_lock("ledger-42") is not None
    client_b.release(healthy_lock)

    # ------------------------------------------------------------------
    # Test 3: Read-Fence Barrier Before Client B Even Writes
    # ------------------------------------------------------------------
    z2 = client_a.acquire("doc-fence", owner_token="w1")
    assert z2 is not None
    clock.advance(11_000)
    h2 = client_b.acquire("doc-fence", owner_token="w2")
    assert h2 is not None
    # Client B places a fence barrier BEFORE reading/processing
    storage.fence("doc-fence", h2.fencing_token)
    # Even before B writes, A's zombie write is rejected!
    zombie_fenced = False
    try:
        storage.write("doc-fence", "corrupt", z2.fencing_token)
    except StaleFencingTokenError:
        zombie_fenced = True
    assert zombie_fenced
    client_b.release(h2)

    # ------------------------------------------------------------------
    # Test 4: Session KeepAlive Multiplexing (10 Locks, 1 Session)
    # ------------------------------------------------------------------
    part0 = service.get_partition(0)
    mux_sess = part0.create_session("batch-worker", ttl_ms=5_000)
    mux_keys = [f"mux-lock-{i}" for i in range(10)]
    for k in mux_keys:
        res = part0.acquire(k, mux_sess.session_id, owner_token="main")
        assert res.acquired is True
    assert len(mux_sess.held_keys) == 10

    # Advance 3s and renew ONCE -> keeps ALL 10 locks alive!
    clock.advance(3_000)
    part0.renew_session(mux_sess.session_id)
    clock.advance(3_000)  # Total 6s > initial 5s, but < 3s + 5s = 8s
    assert part0.reap_expired() == 0
    for k in mux_keys:
        assert part0.inspect_lock(k) is not None

    # Advance another 3s without renewing -> single session expires, freeing ALL 10 locks!
    clock.advance(3_000)
    assert part0.reap_expired() == 1
    for k in mux_keys:
        assert part0.inspect_lock(k) is None

    # ------------------------------------------------------------------
    # Test 5: Raft Leader Failover Preserves Fencing Token Monotonicity
    # ------------------------------------------------------------------
    s_fail = part0.create_session("failover-client", ttl_ms=10_000)
    r_before = part0.acquire("failover-key", s_fail.session_id)
    assert r_before.acquired
    part0.release("failover-key", s_fail.session_id, fencing_token=r_before.fencing_token)

    new_term = part0.simulate_leader_failover()
    assert new_term == 2
    r_after = part0.acquire("failover-key", s_fail.session_id)
    assert r_after.acquired and r_after.fencing_token > r_before.fencing_token
    part0.release("failover-key", s_fail.session_id, fencing_token=r_after.fencing_token)

    # ------------------------------------------------------------------
    # Test 6: Shared/Exclusive RW Lock + Writer-Starvation Prevention
    # ------------------------------------------------------------------
    rw_key = "rw-config"
    s_r1 = part0.create_session("reader-1", ttl_ms=10_000)
    s_r2 = part0.create_session("reader-2", ttl_ms=10_000)
    s_w1 = part0.create_session("writer-1", ttl_ms=10_000)
    s_r3 = part0.create_session("reader-3", ttl_ms=10_000)

    assert part0.acquire(rw_key, s_r1.session_id, mode=LockMode.SHARED).acquired is True
    assert part0.acquire(rw_key, s_r2.session_id, mode=LockMode.SHARED).acquired is True

    # Writer queues up in background thread
    writer_results: List[AcquireResult] = []
    writer_started = threading.Event()

    def _writer_task() -> None:
        writer_started.set()
        writer_results.append(
            part0.acquire(rw_key, s_w1.session_id, mode=LockMode.EXCLUSIVE, wait_timeout_ms=2_000)
        )

    wt = threading.Thread(target=_writer_task)
    wt.start()
    writer_started.wait()
    # Wait briefly until writer is visible in wait_queue
    deadline_t = time.monotonic() + 1.0
    while time.monotonic() < deadline_t:
        entry = part0.inspect_lock(rw_key)
        if entry and entry.has_waiting_writer():
            break
        time.sleep(0.005)

    # Reader-3 arrives AFTER Writer-1 is queued -> MUST NOT starve Writer-1!
    r3_immediate = part0.acquire(rw_key, s_r3.session_id, mode=LockMode.SHARED, wait_timeout_ms=0)
    assert r3_immediate.acquired is False, "New reader must not jump ahead of queued writer"

    # Release both readers -> Writer-1 wakes up and acquires!
    part0.release(rw_key, s_r1.session_id)
    part0.release(rw_key, s_r2.session_id)
    wt.join(timeout=2.0)
    assert len(writer_results) == 1 and writer_results[0].acquired is True
    part0.release(rw_key, s_w1.session_id, fencing_token=writer_results[0].fencing_token)

    # ------------------------------------------------------------------
    # Test 7: Herd-Free Multi-Threaded Contention + Fenced Counter Test
    # ------------------------------------------------------------------
    # Use real SystemMonotonicClock for concurrent blocking stress test
    live_service = ShardedLockService(num_partitions=4, clock=SystemMonotonicClock())
    live_storage = FencedResourceStorage()
    live_storage.write("shared-counter", 0, fencing_token=1)

    num_threads = 8
    increments_per_thread = 25
    errors: List[Exception] = []

    def _worker(worker_idx: int) -> None:
        cli = LockClient(f"worker-{worker_idx}", live_service, ttl_ms=5_000, safety_margin_ms=1_000)
        cli.start_auto_renew(interval_s=0.05)
        try:
            for _ in range(increments_per_thread):
                held = cli.acquire("shared-counter", wait_timeout_ms=5_000)
                assert held is not None, f"worker-{worker_idx} timed out acquiring lock"
                try:
                    assert cli.is_locally_valid(held)
                    rec = live_storage.read("shared-counter", fencing_token=held.fencing_token)
                    current_val = 0 if rec is None else int(rec.value)  # type: ignore[arg-type]
                    live_storage.write(
                        "shared-counter",
                        current_val + 1,
                        fencing_token=held.fencing_token,
                    )
                finally:
                    cli.release(held)
        except Exception as exc:  # pragma: no cover - surfaced below
            errors.append(exc)
        finally:
            cli.stop_auto_renew()

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"Worker errors encountered: {errors}"
    final_rec = live_storage.read("shared-counter")
    expected = num_threads * increments_per_thread
    assert final_rec is not None and final_rec.value == expected, (
        f"Expected {expected}, got {final_rec}"
    )

    print(
        "All Distributed Locking LLD tests passed "
        "(Mutual Exclusion, Reentrancy, Zombie Writer Fencing Rejection, Read-Fence Barrier, "
        "Session Multiplexing, Raft Failover Monotonicity, RW Writer-Starvation Prevention, "
        f"and {num_threads}x{increments_per_thread}={expected} Concurrent Fenced Increments)."
    )


if __name__ == "__main__":
    run_tests()
