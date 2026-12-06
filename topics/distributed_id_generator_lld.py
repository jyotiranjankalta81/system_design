"""Low-Level Design (LLD) reference implementation for a Distributed ID Generator.

Demonstrates production Snowflake & Clock Synchronization architectures:
- Configurable 64-bit Snowflake bit layout (sign + timestamp + optional clock_seq + dc + worker + seq)
- Strategy Pattern for ClockSource (MonotonicWallClock, SimulatedClock, TrueTimeSimulator)
- Hybrid Logical Clock (HLC) preserving causality & monotonicity across physical clock jumps
- Strategy Pattern for ClockDriftPolicy:
  1. WaitOrFailPolicy (spin-wait on tiny NTP jitter <= 5ms; fail-fast on large backward jumps)
  2. ClockSeqExtensionPolicy (zero-downtime epoch/clock_seq increment on backward drift)
  3. LogicalTimeBorrowPolicy (bounded step-ahead during bursts or brief regressions)
- Centralized LeaseRegistryAllocator (ZooKeeper/etcd model) with TTL, heartbeat renewal,
  cooldown window (GC-pause split-brain protection), and last_persisted_ts reboot guard
- Thread-safe SnowflakeGenerator with batch generation, metrics, and lease health checks
- 63-bit bijective FeistelObfuscator for external API ID masking (hiding QPS/timestamps)
"""

from __future__ import annotations

import hashlib
import hmac
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# 1. Exceptions & Domain Models
# ---------------------------------------------------------------------------

JS_MAX_SAFE_INTEGER = (1 << 53) - 1  # 9,007,199,254,740,991
DEFAULT_EPOCH_MS = 1767225600000     # 2026-01-01T00:00:00Z


class ClockMovedBackwardsError(RuntimeError):
    """Raised when wall-clock regression exceeds the allowed drift threshold."""


class LeaseExpiredError(RuntimeError):
    """Raised when a worker's lease has expired or could not be safely acquired."""


class SequenceExhaustedError(RuntimeError):
    """Raised if logical borrowing budget is exhausted under extreme bursts."""


@dataclass(frozen=True)
class SnowflakeParts:
    """Decoded components of a 64-bit Snowflake ID."""
    raw_id: int
    timestamp_ms: int
    clock_seq: int
    datacenter_id: int
    worker_id: int
    sequence: int


@dataclass(frozen=True)
class SnowflakeConfig:
    """Bit-layout and validation rules for 64-bit positive Snowflake IDs."""
    epoch_ms: int = DEFAULT_EPOCH_MS
    timestamp_bits: int = 41
    clock_seq_bits: int = 0
    dc_bits: int = 5
    worker_bits: int = 5
    sequence_bits: int = 12

    def __post_init__(self) -> None:
        total_bits = (
            1
            + self.timestamp_bits
            + self.clock_seq_bits
            + self.dc_bits
            + self.worker_bits
            + self.sequence_bits
        )
        if total_bits != 64:
            raise ValueError(f"Snowflake layout must total 64 bits (1 sign + 63 payload), got {total_bits}")
        if self.timestamp_bits < 30 or self.sequence_bits < 1:
            raise ValueError("Invalid timestamp or sequence bit width")

    @property
    def max_timestamp_delta(self) -> int:
        return (1 << self.timestamp_bits) - 1

    @property
    def max_clock_seq(self) -> int:
        return (1 << self.clock_seq_bits) - 1 if self.clock_seq_bits > 0 else 0

    @property
    def max_dc_id(self) -> int:
        return (1 << self.dc_bits) - 1 if self.dc_bits > 0 else 0

    @property
    def max_worker_id(self) -> int:
        return (1 << self.worker_bits) - 1 if self.worker_bits > 0 else 0

    @property
    def max_sequence(self) -> int:
        return (1 << self.sequence_bits) - 1

    @property
    def worker_shift(self) -> int:
        return self.sequence_bits

    @property
    def dc_shift(self) -> int:
        return self.sequence_bits + self.worker_bits

    @property
    def clock_seq_shift(self) -> int:
        return self.sequence_bits + self.worker_bits + self.dc_bits

    @property
    def timestamp_shift(self) -> int:
        return self.sequence_bits + self.worker_bits + self.dc_bits + self.clock_seq_bits

    def encode(
        self,
        timestamp_ms: int,
        dc_id: int,
        worker_id: int,
        sequence: int,
        clock_seq: int = 0,
    ) -> int:
        delta_ms = timestamp_ms - self.epoch_ms
        if delta_ms < 0 or delta_ms > self.max_timestamp_delta:
            raise ValueError(f"Timestamp delta {delta_ms} out of {self.timestamp_bits}-bit range")
        if not (0 <= clock_seq <= self.max_clock_seq):
            raise ValueError(f"clock_seq {clock_seq} out of range [0, {self.max_clock_seq}]")
        if not (0 <= dc_id <= self.max_dc_id):
            raise ValueError(f"dc_id {dc_id} out of range [0, {self.max_dc_id}]")
        if not (0 <= worker_id <= self.max_worker_id):
            raise ValueError(f"worker_id {worker_id} out of range [0, {self.max_worker_id}]")
        if not (0 <= sequence <= self.max_sequence):
            raise ValueError(f"sequence {sequence} out of range [0, {self.max_sequence}]")

        return (
            (delta_ms << self.timestamp_shift)
            | (clock_seq << self.clock_seq_shift)
            | (dc_id << self.dc_shift)
            | (worker_id << self.worker_shift)
            | sequence
        )

    def decode(self, id_val: int) -> SnowflakeParts:
        if id_val < 0 or id_val >= (1 << 63):
            raise ValueError(f"Invalid positive 64-bit Snowflake ID: {id_val}")

        seq = id_val & self.max_sequence
        worker_id = (id_val >> self.worker_shift) & self.max_worker_id
        dc_id = (id_val >> self.dc_shift) & self.max_dc_id
        clock_seq = (id_val >> self.clock_seq_shift) & self.max_clock_seq if self.clock_seq_bits > 0 else 0
        delta_ms = id_val >> self.timestamp_shift
        return SnowflakeParts(
            raw_id=id_val,
            timestamp_ms=self.epoch_ms + delta_ms,
            clock_seq=clock_seq,
            datacenter_id=dc_id,
            worker_id=worker_id,
            sequence=seq,
        )

    @staticmethod
    def to_json_safe_str(id_val: int) -> str:
        """Serialize 64-bit ID as string for JS/JSON APIs (> 53-bit MAX_SAFE_INTEGER)."""
        return str(id_val)


# ---------------------------------------------------------------------------
# 2. Clock Abstractions: MonotonicWall, Simulated, TrueTime, and HLC
# ---------------------------------------------------------------------------

class ClockSource(ABC):
    """Strategy interface for millisecond clock retrieval and waiting."""

    @abstractmethod
    def now_ms(self) -> int:
        """Return current timestamp in milliseconds since Unix epoch."""

    @abstractmethod
    def sleep_ms(self, ms: float) -> None:
        """Sleep or yield for `ms` milliseconds."""


class MonotonicWallClock(ClockSource):
    """Anchors wall time at startup and advances using CLOCK_MONOTONIC.

    Immune to in-process NTP backward steps, while periodically re-checking
    gross wall-clock divergence if desired.
    """

    def __init__(self) -> None:
        self._wall_origin_ms = time.time_ns() // 1_000_000
        self._mono_origin_ns = time.monotonic_ns()

    def now_ms(self) -> int:
        elapsed_ms = (time.monotonic_ns() - self._mono_origin_ns) // 1_000_000
        return self._wall_origin_ms + elapsed_ms

    def sleep_ms(self, ms: float) -> None:
        if ms > 0:
            time.sleep(ms / 1000.0)


class SimulatedClock(ClockSource):
    """Deterministic clock for testing NTP backward jumps, rollovers, and leases."""

    def __init__(
        self,
        initial_ms: int = DEFAULT_EPOCH_MS + 10_000,
        auto_advance_on_sleep: bool = True,
    ) -> None:
        self._lock = threading.Lock()
        self._now_ms = initial_ms
        self.auto_advance_on_sleep = auto_advance_on_sleep
        self.total_slept_ms: float = 0.0

    def now_ms(self) -> int:
        with self._lock:
            return self._now_ms

    def advance(self, delta_ms: int) -> int:
        with self._lock:
            self._now_ms += delta_ms
            return self._now_ms

    def set_time(self, timestamp_ms: int) -> None:
        with self._lock:
            self._now_ms = timestamp_ms

    def sleep_ms(self, ms: float) -> None:
        with self._lock:
            self.total_slept_ms += max(0.0, ms)
            if self.auto_advance_on_sleep and ms > 0:
                # Advance by at least 1 ms when waiting for next millisecond tick.
                step = max(1, int(ms))
                self._now_ms += step


@dataclass(frozen=True)
class TrueTimeInterval:
    """Google Spanner-style bounded uncertainty interval [earliest, latest]."""
    earliest_ms: int
    latest_ms: int

    @property
    def epsilon_ms(self) -> float:
        return (self.latest_ms - self.earliest_ms) / 2.0


class TrueTimeSimulator:
    """Simulates TrueTime API (now() -> [t-eps, t+eps]) and commit-wait."""

    def __init__(self, clock: ClockSource, uncertainty_epsilon_ms: int = 3) -> None:
        if uncertainty_epsilon_ms < 0:
            raise ValueError("uncertainty_epsilon_ms must be >= 0")
        self._clock = clock
        self._eps = uncertainty_epsilon_ms

    def now(self) -> TrueTimeInterval:
        center = self._clock.now_ms()
        return TrueTimeInterval(center - self._eps, center + self._eps)

    def after(self, timestamp_ms: int) -> bool:
        return self.now().earliest_ms > timestamp_ms

    def commit_wait(self, commit_ts_ms: int) -> int:
        """Block until `TrueTime.now().earliest_ms > commit_ts_ms` for external consistency."""
        while True:
            interval = self.now()
            if interval.earliest_ms > commit_ts_ms:
                return interval.earliest_ms
            wait_needed = (commit_ts_ms - interval.earliest_ms) + 1
            self._clock.sleep_ms(wait_needed)


@dataclass(frozen=True, order=True)
class HLCState:
    """Immutable Hybrid Logical Clock timestamp: (physical_ms, logical)."""
    physical_ms: int
    logical: int


class HybridLogicalClock:
    """Thread-safe Hybrid Logical Clock (CockroachDB / Yugabyte pattern).

    Guarantees strict monotonicity and causal ordering even when the underlying
    physical clock jumps backward.
    """

    def __init__(self, clock: ClockSource) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._state = HLCState(physical_ms=clock.now_ms(), logical=0)

    def now(self) -> HLCState:
        """Advance local HLC for a local event."""
        with self._lock:
            pt = self._clock.now_ms()
            old_pt, old_l = self._state.physical_ms, self._state.logical
            if pt > old_pt:
                self._state = HLCState(physical_ms=pt, logical=0)
            else:
                self._state = HLCState(physical_ms=old_pt, logical=old_l + 1)
            return self._state

    def update(self, remote: HLCState) -> HLCState:
        """Merge remote causal HLC state upon receiving an RPC/message."""
        with self._lock:
            pt = self._clock.now_ms()
            old_pt, old_l = self._state.physical_ms, self._state.logical
            new_pt = max(pt, old_pt, remote.physical_ms)

            if new_pt == old_pt == remote.physical_ms:
                new_l = max(old_l, remote.logical) + 1
            elif new_pt == old_pt:
                new_l = old_l + 1
            elif new_pt == remote.physical_ms:
                new_l = remote.logical + 1
            else:
                new_l = 0

            self._state = HLCState(physical_ms=new_pt, logical=new_l)
            return self._state


# ---------------------------------------------------------------------------
# 3. Backward Clock Drift Policies (Strategy Pattern)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class DriftResolution:
    timestamp_ms: int
    clock_seq: int
    sequence: int
    recovered_after_wait: bool = False


class ClockDriftPolicy(ABC):
    """Defines how Snowflake reacts when `now_ms < last_timestamp`."""

    @abstractmethod
    def handle_backward_clock(
        self,
        clock: ClockSource,
        last_timestamp_ms: int,
        current_ms: int,
        clock_seq: int,
        config: SnowflakeConfig,
    ) -> DriftResolution:
        """Return resolved (timestamp_ms, clock_seq, sequence) or raise."""


class WaitOrFailPolicy(ClockDriftPolicy):
    """Spin-wait for tiny NTP jitter (<= max_wait_ms); fail fast on larger drift."""

    def __init__(self, max_wait_ms: int = 5, max_spin_iterations: int = 100) -> None:
        self.max_wait_ms = max_wait_ms
        self.max_spin_iterations = max_spin_iterations

    def handle_backward_clock(
        self,
        clock: ClockSource,
        last_timestamp_ms: int,
        current_ms: int,
        clock_seq: int,
        config: SnowflakeConfig,
    ) -> DriftResolution:
        offset = last_timestamp_ms - current_ms
        if offset > self.max_wait_ms:
            raise ClockMovedBackwardsError(
                f"Clock moved backwards by {offset} ms (exceeds max_wait_ms={self.max_wait_ms})"
            )

        for _ in range(self.max_spin_iterations):
            clock.sleep_ms(max(1, offset))
            now = clock.now_ms()
            if now >= last_timestamp_ms:
                return DriftResolution(
                    timestamp_ms=now,
                    clock_seq=clock_seq,
                    sequence=0,
                    recovered_after_wait=True,
                )
            offset = last_timestamp_ms - now

        raise ClockMovedBackwardsError(
            f"Clock failed to catch up to {last_timestamp_ms} after {self.max_spin_iterations} waits"
        )


class ClockSeqExtensionPolicy(ClockDriftPolicy):
    """Increment `clock_seq` bits on backward drift for zero-downtime operation."""

    def handle_backward_clock(
        self,
        clock: ClockSource,
        last_timestamp_ms: int,
        current_ms: int,
        clock_seq: int,
        config: SnowflakeConfig,
    ) -> DriftResolution:
        if config.clock_seq_bits <= 0:
            raise ValueError("ClockSeqExtensionPolicy requires SnowflakeConfig.clock_seq_bits > 0")
        next_clock_seq = (clock_seq + 1) & config.max_clock_seq
        if next_clock_seq == 0 and current_ms <= last_timestamp_ms:
            # Wrapped around all clock_seq values; must not collide with earlier epoch
            raise ClockMovedBackwardsError("clock_seq extension bits exhausted during repeated backward jumps")
        return DriftResolution(
            timestamp_ms=current_ms,
            clock_seq=next_clock_seq,
            sequence=0,
            recovered_after_wait=False,
        )


class LogicalTimeBorrowPolicy(ClockDriftPolicy):
    """Advance logical timestamp forward up to `max_borrow_ms` during brief regressions."""

    def __init__(self, max_borrow_ms: int = 500) -> None:
        self.max_borrow_ms = max_borrow_ms

    def handle_backward_clock(
        self,
        clock: ClockSource,
        last_timestamp_ms: int,
        current_ms: int,
        clock_seq: int,
        config: SnowflakeConfig,
    ) -> DriftResolution:
        lead = last_timestamp_ms - current_ms
        if lead > self.max_borrow_ms:
            raise ClockMovedBackwardsError(
                f"Logical clock lead {lead} ms exceeds max_borrow_ms={self.max_borrow_ms}"
            )
        # Keep using last_timestamp_ms (caller advances sequence or steps +1ms on seq overflow)
        return DriftResolution(
            timestamp_ms=last_timestamp_ms,
            clock_seq=clock_seq,
            sequence=0,
            recovered_after_wait=False,
        )


# ---------------------------------------------------------------------------
# 4. Worker ID Lease Coordinator (ZooKeeper / etcd Control Plane Model)
# ---------------------------------------------------------------------------

@dataclass
class WorkerLease:
    datacenter_id: int
    worker_id: int
    owner_instance_id: str
    fencing_token: int
    acquired_at_ms: int
    expires_at_ms: int
    last_persisted_ts_ms: int


class WorkerIdAllocator(ABC):
    @abstractmethod
    def acquire(self, dc_id: int, owner_instance_id: str, now_ms: int) -> WorkerLease:
        """Acquire a unique worker ID lease in the given datacenter."""

    @abstractmethod
    def renew(self, lease: WorkerLease, last_generated_ts_ms: int, now_ms: int) -> WorkerLease:
        """Renew lease TTL and checkpoint last_generated_ts_ms."""

    @abstractmethod
    def release(self, lease: WorkerLease, last_generated_ts_ms: int, now_ms: int) -> None:
        """Gracefully release worker ID lease."""


class LeaseRegistryAllocator(WorkerIdAllocator):
    """Simulates ZooKeeper/etcd worker ID lease registry with cooldown & reboot guard.

    Key protections:
    1. Prevents duplicate active assignments of `(dc_id, worker_id)`.
    2. Enforces `cooldown_ms` after expiry/release so a GC-paused old worker
       cannot collide with a newly assigned worker.
    3. Tracks `last_persisted_ts_ms` per slot and rejects/delays startup if the
       joining host's wall clock is behind the last timestamp issued on that slot.
    """

    def __init__(
        self,
        config: SnowflakeConfig,
        lease_ttl_ms: int = 10_000,
        cooldown_ms: int = 5_000,
    ) -> None:
        self._config = config
        self._lease_ttl_ms = lease_ttl_ms
        self._cooldown_ms = cooldown_ms
        self._lock = threading.Lock()
        self._fencing_seq = 0
        # Key: (dc_id, worker_id) -> WorkerLease
        self._active: Dict[Tuple[int, int], WorkerLease] = {}
        # Key: (dc_id, worker_id) -> (cooldown_until_ms, last_persisted_ts_ms)
        self._history: Dict[Tuple[int, int], Tuple[int, int]] = {}

    def acquire(self, dc_id: int, owner_instance_id: str, now_ms: int) -> WorkerLease:
        if not (0 <= dc_id <= self._config.max_dc_id):
            raise ValueError(f"dc_id {dc_id} out of range")

        with self._lock:
            # First expire stale leases into history with cooldown
            for key, existing in list(self._active.items()):
                if now_ms >= existing.expires_at_ms:
                    del self._active[key]
                    self._history[key] = (
                        existing.expires_at_ms + self._cooldown_ms,
                        existing.last_persisted_ts_ms,
                    )

            for wid in range(self._config.max_worker_id + 1):
                key = (dc_id, wid)
                if key in self._active:
                    continue

                cooldown_until, last_persisted_ts = self._history.get(key, (0, 0))
                if now_ms < cooldown_until:
                    continue
                if now_ms <= last_persisted_ts:
                    # Slot cannot be safely handed to a host with an older wall clock!
                    continue

                self._fencing_seq += 1
                lease = WorkerLease(
                    datacenter_id=dc_id,
                    worker_id=wid,
                    owner_instance_id=owner_instance_id,
                    fencing_token=self._fencing_seq,
                    acquired_at_ms=now_ms,
                    expires_at_ms=now_ms + self._lease_ttl_ms,
                    last_persisted_ts_ms=now_ms,
                )
                self._active[key] = lease
                return lease

            raise LeaseExpiredError(
                f"No safe worker IDs available in dc={dc_id} at now_ms={now_ms}"
            )

    def renew(self, lease: WorkerLease, last_generated_ts_ms: int, now_ms: int) -> WorkerLease:
        key = (lease.datacenter_id, lease.worker_id)
        with self._lock:
            current = self._active.get(key)
            if (
                current is None
                or current.fencing_token != lease.fencing_token
                or current.owner_instance_id != lease.owner_instance_id
                or now_ms >= current.expires_at_ms
            ):
                raise LeaseExpiredError(f"Lease lost for {key} (fencing={lease.fencing_token})")

            updated = WorkerLease(
                datacenter_id=current.datacenter_id,
                worker_id=current.worker_id,
                owner_instance_id=current.owner_instance_id,
                fencing_token=current.fencing_token,
                acquired_at_ms=current.acquired_at_ms,
                expires_at_ms=now_ms + self._lease_ttl_ms,
                last_persisted_ts_ms=max(current.last_persisted_ts_ms, last_generated_ts_ms),
            )
            self._active[key] = updated
            return updated

    def release(self, lease: WorkerLease, last_generated_ts_ms: int, now_ms: int) -> None:
        key = (lease.datacenter_id, lease.worker_id)
        with self._lock:
            current = self._active.get(key)
            if current and current.fencing_token == lease.fencing_token:
                del self._active[key]
                self._history[key] = (
                    now_ms + self._cooldown_ms,
                    max(current.last_persisted_ts_ms, last_generated_ts_ms),
                )


# ---------------------------------------------------------------------------
# 5. Thread-Safe Snowflake Generator
# ---------------------------------------------------------------------------

@dataclass
class GeneratorMetrics:
    generated_count: int = 0
    sequence_waits: int = 0
    clock_regressions: int = 0
    drift_failures: int = 0


class SnowflakeGenerator:
    """Thread-safe 64-bit Snowflake ID generator with clock & lease safeguards."""

    def __init__(
        self,
        datacenter_id: int,
        worker_id: int,
        config: Optional[SnowflakeConfig] = None,
        clock: Optional[ClockSource] = None,
        drift_policy: Optional[ClockDriftPolicy] = None,
        allow_logical_borrow_on_seq_overflow: bool = False,
        max_logical_lead_ms: int = 500,
    ) -> None:
        self.config = config or SnowflakeConfig()
        if not (0 <= datacenter_id <= self.config.max_dc_id):
            raise ValueError(f"datacenter_id {datacenter_id} out of range")
        if not (0 <= worker_id <= self.config.max_worker_id):
            raise ValueError(f"worker_id {worker_id} out of range")

        self.datacenter_id = datacenter_id
        self.worker_id = worker_id
        self.clock = clock or MonotonicWallClock()
        self.drift_policy = drift_policy or WaitOrFailPolicy(max_wait_ms=5)
        self.allow_logical_borrow_on_seq_overflow = allow_logical_borrow_on_seq_overflow
        self.max_logical_lead_ms = max_logical_lead_ms

        self._lock = threading.Lock()
        self._last_timestamp_ms: int = -1
        self._sequence: int = 0
        self._clock_seq: int = 0
        self.metrics = GeneratorMetrics()

    @property
    def last_timestamp_ms(self) -> int:
        with self._lock:
            return self._last_timestamp_ms

    def _wait_next_millis(self, last_ts: int) -> int:
        self.metrics.sequence_waits += 1
        now = self.clock.now_ms()
        while now <= last_ts:
            self.clock.sleep_ms(1)
            now = self.clock.now_ms()
        return now

    def next_id(self) -> int:
        """Generate a single globally unique, k-sorted 64-bit positive integer."""
        with self._lock:
            now_ms = self.clock.now_ms()

            if now_ms < self._last_timestamp_ms:
                self.metrics.clock_regressions += 1
                try:
                    res = self.drift_policy.handle_backward_clock(
                        clock=self.clock,
                        last_timestamp_ms=self._last_timestamp_ms,
                        current_ms=now_ms,
                        clock_seq=self._clock_seq,
                        config=self.config,
                    )
                except ClockMovedBackwardsError:
                    self.metrics.drift_failures += 1
                    raise

                if res.clock_seq != self._clock_seq:
                    # New clock_seq epoch guarantees uniqueness even at same/older timestamp
                    now_ms = res.timestamp_ms
                    self._clock_seq = res.clock_seq
                    self._sequence = res.sequence
                elif res.timestamp_ms > self._last_timestamp_ms:
                    now_ms = res.timestamp_ms
                    self._sequence = 0
                elif res.timestamp_ms == self._last_timestamp_ms:
                    # Caught up to exact same ms (or logical borrow): continue from current sequence!
                    now_ms = res.timestamp_ms
                    self._sequence = (self._sequence + 1) & self.config.max_sequence
                    if self._sequence == 0:
                        now_ms = self._advance_on_overflow(now_ms)
                else:
                    self.metrics.drift_failures += 1
                    raise ClockMovedBackwardsError("Resolved timestamp remained behind last_timestamp_ms")

            elif now_ms == self._last_timestamp_ms:
                self._sequence = (self._sequence + 1) & self.config.max_sequence
                if self._sequence == 0:
                    now_ms = self._advance_on_overflow(now_ms)
            else:
                self._sequence = 0

            self._last_timestamp_ms = now_ms
            self.metrics.generated_count += 1

            return self.config.encode(
                timestamp_ms=now_ms,
                dc_id=self.datacenter_id,
                worker_id=self.worker_id,
                sequence=self._sequence,
                clock_seq=self._clock_seq,
            )

    def _advance_on_overflow(self, current_ts: int) -> int:
        if self.allow_logical_borrow_on_seq_overflow:
            real_now = self.clock.now_ms()
            if (current_ts + 1) - real_now <= self.max_logical_lead_ms:
                return current_ts + 1
        return self._wait_next_millis(current_ts)

    def next_batch(self, count: int) -> List[int]:
        """Generate `count` unique IDs in order."""
        if count <= 0:
            raise ValueError("count must be positive")
        return [self.next_id() for _ in range(count)]


# ---------------------------------------------------------------------------
# 6. Bonus Differentiator: 63-Bit Bijective Feistel Obfuscator
# ---------------------------------------------------------------------------

class FeistelObfuscator63:
    """Format-preserving bijective 63-bit Feistel cipher.

    Masks internal Snowflake timestamps & business QPS from external API
    consumers while remaining a reversible positive 64-bit integer (`0..2^63-1`).
    """

    def __init__(self, secret_key: bytes, rounds: int = 4) -> None:
        if rounds <= 0 or rounds % 2 != 0:
            raise ValueError("rounds must be a positive even integer")
        self._key = secret_key
        self._rounds = rounds

    def _round_fn(self, right: int, round_idx: int) -> int:
        msg = right.to_bytes(8, "big") + round_idx.to_bytes(2, "big")
        digest = hmac.new(self._key, msg, hashlib.sha256).digest()
        return int.from_bytes(digest[:8], "big")

    def obfuscate(self, id_val: int) -> int:
        if id_val < 0 or id_val >= (1 << 63):
            raise ValueError("id_val must be in [0, 2^63 - 1]")
        left = id_val >> 32             # 31 bits
        right = id_val & 0xFFFFFFFF     # 32 bits

        for r in range(self._rounds):
            mask = 0x7FFFFFFF if (r % 2 == 0) else 0xFFFFFFFF
            f = self._round_fn(right, r) & mask
            left, right = right, left ^ f

        return (left << 32) | right

    def deobfuscate(self, masked_val: int) -> int:
        if masked_val < 0 or masked_val >= (1 << 63):
            raise ValueError("masked_val must be in [0, 2^63 - 1]")
        left = masked_val >> 32
        right = masked_val & 0xFFFFFFFF

        for r in range(self._rounds - 1, -1, -1):
            prev_right = left
            mask = 0x7FFFFFFF if (r % 2 == 0) else 0xFFFFFFFF
            f = self._round_fn(prev_right, r) & mask
            prev_left = right ^ f
            left, right = prev_left, prev_right

        return (left << 32) | right


# ---------------------------------------------------------------------------
# 7. Comprehensive Self-Tests & Demonstrations
# ---------------------------------------------------------------------------

def run_tests() -> None:
    cfg = SnowflakeConfig()

    # 1. Encode / Decode roundtrip & JS safe-string check
    # 30 days past custom epoch already exceeds JS 53-bit MAX_SAFE_INTEGER
    ts = DEFAULT_EPOCH_MS + (30 * 24 * 60 * 60 * 1000)
    encoded = cfg.encode(timestamp_ms=ts, dc_id=3, worker_id=17, sequence=4095)
    parts = cfg.decode(encoded)
    assert parts.timestamp_ms == ts
    assert parts.datacenter_id == 3
    assert parts.worker_id == 17
    assert parts.sequence == 4095
    assert encoded > JS_MAX_SAFE_INTEGER
    assert SnowflakeConfig.to_json_safe_str(encoded) == str(encoded)

    # 2. Monotonicity & Sequence Rollover (> 4096 IDs in same ms triggers wait)
    sim_clock = SimulatedClock(initial_ms=DEFAULT_EPOCH_MS + 50_000)
    gen = SnowflakeGenerator(datacenter_id=1, worker_id=5, config=cfg, clock=sim_clock)
    batch = gen.next_batch(5_000)
    assert len(batch) == len(set(batch)) == 5_000
    assert all(batch[i] < batch[i + 1] for i in range(len(batch) - 1))
    assert gen.metrics.sequence_waits == 1  # 4096..4999 rolled over cleanly into next ms

    # 3. Small backward drift (3 ms <= 5 ms) -> waits and recovers with zero duplicates
    last_id = gen.next_id()
    sim_clock.advance(-3)
    recovered_id = gen.next_id()
    assert recovered_id > last_id
    assert gen.metrics.clock_regressions == 1
    assert gen.metrics.drift_failures == 0

    # 4. Large backward drift (50 ms > 5 ms) -> WaitOrFailPolicy fails fast
    sim_clock_fail = SimulatedClock(initial_ms=DEFAULT_EPOCH_MS + 60_000, auto_advance_on_sleep=False)
    gen_fail = SnowflakeGenerator(datacenter_id=0, worker_id=1, config=cfg, clock=sim_clock_fail)
    _ = gen_fail.next_id()
    sim_clock_fail.advance(-50)
    failed = False
    try:
        gen_fail.next_id()
    except ClockMovedBackwardsError:
        failed = True
    assert failed, "Expected ClockMovedBackwardsError on 50ms backward jump"
    assert gen_fail.metrics.drift_failures == 1

    # 5. ClockSeqExtensionPolicy survives large backward drift (500ms) with zero duplicates
    ext_cfg = SnowflakeConfig(
        timestamp_bits=41,
        clock_seq_bits=2,
        dc_bits=4,
        worker_bits=4,
        sequence_bits=12,
    )
    ext_clock = SimulatedClock(initial_ms=DEFAULT_EPOCH_MS + 80_000, auto_advance_on_sleep=False)
    ext_gen = SnowflakeGenerator(
        datacenter_id=2,
        worker_id=9,
        config=ext_cfg,
        clock=ext_clock,
        drift_policy=ClockSeqExtensionPolicy(),
    )
    pre_jump = ext_gen.next_batch(100)
    ext_clock.advance(-500)
    post_jump = ext_gen.next_batch(100)
    assert len(set(pre_jump) | set(post_jump)) == 200
    assert ext_cfg.decode(post_jump[0]).clock_seq == 1

    # 6. LogicalTimeBorrowPolicy handles sequence bursts without blocking
    burst_clock = SimulatedClock(initial_ms=DEFAULT_EPOCH_MS + 90_000, auto_advance_on_sleep=False)
    burst_gen = SnowflakeGenerator(
        datacenter_id=0,
        worker_id=2,
        config=cfg,
        clock=burst_clock,
        drift_policy=LogicalTimeBorrowPolicy(max_borrow_ms=50),
        allow_logical_borrow_on_seq_overflow=True,
        max_logical_lead_ms=50,
    )
    burst_ids = burst_gen.next_batch(10_000)  # > 2ms worth of 4096/ms without advancing burst_clock!
    assert len(set(burst_ids)) == 10_000
    assert burst_ids[-1] > burst_ids[0]

    # 7. Hybrid Logical Clock (HLC) stays monotonic even when physical clock jumps backward
    hlc_clock = SimulatedClock(initial_ms=1_000_000, auto_advance_on_sleep=False)
    hlc_a = HybridLogicalClock(hlc_clock)
    hlc_b = HybridLogicalClock(SimulatedClock(initial_ms=999_500, auto_advance_on_sleep=False))
    s1 = hlc_a.now()  # (1_000_000, 1)
    hlc_clock.advance(-200)  # Physical clock jumps backward 200ms!
    s2 = hlc_a.now()
    assert s2 > s1 and s2.physical_ms == 1_000_000 and s2.logical == 2
    # Causal message from A to lagging node B pulls B forward
    s3 = hlc_b.update(s2)
    assert s3 > s2 and s3.physical_ms == 1_000_000 and s3.logical == 3

    # 8. TrueTime commit-wait guarantees external ordering across epsilon uncertainty
    tt_clock = SimulatedClock(initial_ms=2_000_000, auto_advance_on_sleep=True)
    tt = TrueTimeSimulator(tt_clock, uncertainty_epsilon_ms=3)
    commit_ts = tt.now().latest_ms  # 2_000_003
    observed_after = tt.commit_wait(commit_ts)
    assert observed_after > commit_ts

    # 9. LeaseRegistryAllocator: unique slots, cooldown, and reboot clock-regression guard
    registry = LeaseRegistryAllocator(cfg, lease_ttl_ms=5_000, cooldown_ms=3_000)
    t0 = DEFAULT_EPOCH_MS + 100_000
    lease1 = registry.acquire(dc_id=0, owner_instance_id="pod-a", now_ms=t0)
    lease2 = registry.acquire(dc_id=0, owner_instance_id="pod-b", now_ms=t0)
    assert lease1.worker_id == 0 and lease2.worker_id == 1
    # Renew lease1 with latest timestamp
    lease1 = registry.renew(lease1, last_generated_ts_ms=t0 + 2_000, now_ms=t0 + 1_000)
    registry.release(lease1, last_generated_ts_ms=t0 + 2_000, now_ms=t0 + 1_500)
    # Within cooldown (t0 + 2_000 < release + 3_000), worker_id 0 must NOT be reassigned!
    lease3 = registry.acquire(dc_id=0, owner_instance_id="pod-c", now_ms=t0 + 2_000)
    assert lease3.worker_id == 2
    # After cooldown passes (t0 + 5_000), worker_id 0 becomes safely reusable
    lease4 = registry.acquire(dc_id=0, owner_instance_id="pod-d", now_ms=t0 + 5_000)
    assert lease4.worker_id == 0

    # 10. Multi-threaded Concurrency Stress Test across multiple workers & DCs
    workers = [
        SnowflakeGenerator(datacenter_id=dc, worker_id=w, config=cfg, clock=MonotonicWallClock())
        for dc in range(2)
        for w in range(4)
    ]
    results: List[List[int]] = [[] for _ in workers]

    def run_worker(idx: int) -> None:
        results[idx] = workers[idx].next_batch(2_500)

    threads = [threading.Thread(target=run_worker, args=(i,)) for i in range(len(workers))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    all_ids = [id_val for chunk in results for id_val in chunk]
    assert len(all_ids) == 20_000
    assert len(set(all_ids)) == 20_000, "Collision detected under multi-threaded generation!"

    # 11. 63-bit Feistel Obfuscator bijectivity check
    obf = FeistelObfuscator63(secret_key=b"super-secret-snowflake-key", rounds=4)
    masked_set = set()
    for sample_id in all_ids[:500]:
        masked = obf.obfuscate(sample_id)
        assert 0 <= masked < (1 << 63)
        assert obf.deobfuscate(masked) == sample_id
        masked_set.add(masked)
    assert len(masked_set) == 500

    print(
        "All Distributed ID Generator LLD tests passed "
        "(64-bit Codec, Sequence Rollover, NTP Small/Large Drift Policies, "
        "ClockSeq Extension, Logical Time Borrow, HLC Causality, TrueTime Commit-Wait, "
        "Lease Cooldown/Fencing, 20,000 concurrent multi-worker IDs, Feistel Obfuscation)."
    )


if __name__ == "__main__":
    run_tests()
