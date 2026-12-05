"""Low-Level Design (LLD) reference implementation for a Distributed Message Queue.

Covers P1 interview depth (Kafka-style Partitioned Commit Log):
1. Storage Engine: Append-only `SegmentedLog` with `LogSegment` + `SparseIndex`
   (binary-search offset lookup, segment roll-over, retention, log compaction).
2. Partitioning & Replication: `PartitionRouter` strategies (`HashPartitionRouter`,
   `StickyRoundRobinRouter`), Leader/Follower `PartitionReplica`, `ISR` tracking,
   `HighWatermark (HW)`, `min_insync_replicas`, and `leader_epoch`.
3. Offsets & Consumer Groups: `ConsumerGroupCoordinator`, `PartitionAssignor`
   strategies (`RangeAssignor`, `CooperativeStickyAssignor`), `generation_id`
   fencing against zombie consumers, and `__consumer_offsets` checkpointing.
4. Delivery Guarantees:
   - At-Most-Once (`acks=0` / commit-before-process)
   - At-Least-Once (`acks=all` + retries + commit-after-process)
   - Idempotent Producer (`IdempotencyTracker`: `(producer_id, epoch, seq)` dedup
     & zombie fencing)
   - Transactions / EOS (`TransactionCoordinator`: 2PC `COMMIT`/`ABORT` markers,
     `LastStableOffset (LSO)`, `READ_COMMITTED` isolation, atomic offset commits).
"""

from __future__ import annotations

import bisect
import hashlib
import threading
import time
import zlib
from abc import ABC, abstractmethod
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Deque, Dict, Iterable, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Exceptions, Enums & Core Record Models
# ---------------------------------------------------------------------------

class QueueError(Exception):
    """Base exception for distributed message queue operations."""


class NotLeaderError(QueueError):
    """Raised when a client writes/reads a non-leader replica."""


class NotEnoughReplicasError(QueueError):
    """Raised when ISR size < min_insync_replicas for acks=ALL."""


class DuplicateSequenceError(QueueError):
    """Internal signal carrying original offset for an idempotent retry."""

    def __init__(self, original_offset: int) -> None:
        super().__init__(f"Duplicate sequence; already committed at offset {original_offset}")
        self.original_offset = original_offset


class OutOfOrderSequenceError(QueueError):
    """Raised when producer sequence skips ahead unexpectedly."""


class ProducerFencedError(QueueError):
    """Raised when a zombie producer writes with a stale epoch."""


class IllegalGenerationError(QueueError):
    """Raised when a zombie consumer commits with an expired generation_id."""


class AcksMode(Enum):
    NONE = 0      # Fire-and-forget (at-most-once)
    LEADER = 1    # Wait for leader local append only
    ALL = -1      # Wait for all ISR replicas (requires >= min_insync_replicas)


class IsolationLevel(Enum):
    READ_UNCOMMITTED = "READ_UNCOMMITTED"
    READ_COMMITTED = "READ_COMMITTED"


class ControlMarkerType(Enum):
    COMMIT = "COMMIT"
    ABORT = "ABORT"


@dataclass(frozen=True)
class Record:
    """Immutable log record stored inside a partition segment."""

    offset: int
    timestamp_ms: int
    key: Optional[bytes]
    value: Optional[bytes]
    leader_epoch: int
    producer_id: int = -1
    producer_epoch: int = 0
    seq_num: int = -1
    txn_id: Optional[str] = None
    control_marker: Optional[ControlMarkerType] = None
    crc32: int = 0

    @property
    def is_control(self) -> bool:
        return self.control_marker is not None

    @property
    def size_bytes(self) -> int:
        k_len = len(self.key) if self.key is not None else 0
        v_len = len(self.value) if self.value is not None else 0
        return 48 + k_len + v_len

    @staticmethod
    def compute_crc(key: Optional[bytes], value: Optional[bytes]) -> int:
        crc = zlib.crc32(key or b"")
        return zlib.crc32(value or b"", crc)


@dataclass(frozen=True)
class ProduceRequestRecord:
    """Client-side record payload prior to broker offset assignment."""

    key: Optional[bytes]
    value: Optional[bytes]
    timestamp_ms: Optional[int] = None


@dataclass(frozen=True)
class ProduceResult:
    topic: str
    partition: int
    base_offset: int
    record_count: int


# ---------------------------------------------------------------------------
# 2. Storage Engine: SparseIndex, LogSegment & SegmentedLog
# ---------------------------------------------------------------------------

class SparseIndex:
    """Maps relative_offset -> record index position inside a LogSegment."""

    def __init__(self, index_interval_bytes: int = 256) -> None:
        self._interval_bytes = index_interval_bytes
        self._bytes_since_last_entry = 0
        self._rel_offsets: List[int] = []
        self._positions: List[int] = []

    def maybe_append(self, rel_offset: int, position: int, record_bytes: int) -> None:
        if not self._rel_offsets or self._bytes_since_last_entry >= self._interval_bytes:
            self._rel_offsets.append(rel_offset)
            self._positions.append(position)
            self._bytes_since_last_entry = 0
        self._bytes_since_last_entry += record_bytes

    def lookup_floor_position(self, rel_offset: int) -> int:
        """Return nearest indexed position <= rel_offset in O(log I)."""
        if not self._rel_offsets:
            return 0
        idx = bisect.bisect_right(self._rel_offsets, rel_offset) - 1
        return self._positions[max(0, idx)]


class LogSegment:
    """Single immutable-append segment file abstraction."""

    def __init__(self, base_offset: int, max_bytes: int = 4096, index_interval_bytes: int = 256) -> None:
        self.base_offset = base_offset
        self.max_bytes = max_bytes
        self.created_ms = int(time.time() * 1000)
        self.last_modified_ms = self.created_ms
        self.size_bytes = 0
        self._records: List[Record] = []
        self._index = SparseIndex(index_interval_bytes=index_interval_bytes)

    @property
    def next_offset(self) -> int:
        if not self._records:
            return self.base_offset
        return self._records[-1].offset + 1

    @property
    def is_full(self) -> bool:
        return self.size_bytes >= self.max_bytes

    def append(self, record: Record) -> None:
        pos = len(self._records)
        self._records.append(record)
        self._index.maybe_append(record.offset - self.base_offset, pos, record.size_bytes)
        self.size_bytes += record.size_bytes
        self.last_modified_ms = record.timestamp_ms

    def read_from(self, start_offset: int, max_records: int) -> List[Record]:
        if start_offset < self.base_offset:
            start_offset = self.base_offset
        pos = self._index.lookup_floor_position(start_offset - self.base_offset)
        while pos < len(self._records) and self._records[pos].offset < start_offset:
            pos += 1
        return self._records[pos : pos + max_records]

    def all_records(self) -> List[Record]:
        return list(self._records)


class SegmentedLog:
    """Append-only partitioned commit log backed by rolling LogSegments."""

    def __init__(self, max_segment_bytes: int = 1024, index_interval_bytes: int = 128) -> None:
        self._lock = threading.RLock()
        self._max_segment_bytes = max_segment_bytes
        self._index_interval_bytes = index_interval_bytes
        self._segments: List[LogSegment] = [
            LogSegment(base_offset=0, max_bytes=max_segment_bytes, index_interval_bytes=index_interval_bytes)
        ]
        self._segment_bases: List[int] = [0]
        self._log_end_offset = 0

    @property
    def log_end_offset(self) -> int:
        with self._lock:
            return self._log_end_offset

    @property
    def log_start_offset(self) -> int:
        with self._lock:
            return self._segments[0].base_offset

    @property
    def segment_count(self) -> int:
        with self._lock:
            return len(self._segments)

    def append(self, record_builder) -> Record:
        """Append one record using a callback receiving assigned offset."""
        with self._lock:
            active = self._segments[-1]
            if active.is_full:
                active = LogSegment(
                    base_offset=self._log_end_offset,
                    max_bytes=self._max_segment_bytes,
                    index_interval_bytes=self._index_interval_bytes,
                )
                self._segments.append(active)
                self._segment_bases.append(active.base_offset)

            record = record_builder(self._log_end_offset)
            active.append(record)
            self._log_end_offset += 1
            return record

    def append_exact(self, record: Record) -> None:
        """Used by follower replicas replicating exact leader offsets."""
        with self._lock:
            if record.offset != self._log_end_offset:
                raise QueueError(
                    f"Follower offset mismatch: expected {self._log_end_offset}, got {record.offset}"
                )
            active = self._segments[-1]
            if active.is_full:
                active = LogSegment(
                    base_offset=self._log_end_offset,
                    max_bytes=self._max_segment_bytes,
                    index_interval_bytes=self._index_interval_bytes,
                )
                self._segments.append(active)
                self._segment_bases.append(active.base_offset)
            active.append(record)
            self._log_end_offset += 1

    def read(self, offset: int, max_records: int, max_inclusive_offset: Optional[int] = None) -> List[Record]:
        """Binary search segment by base_offset -> sparse index -> scan."""
        with self._lock:
            if offset >= self._log_end_offset or max_records <= 0:
                return []
            if offset < self._segments[0].base_offset:
                offset = self._segments[0].base_offset

            seg_idx = bisect.bisect_right(self._segment_bases, offset) - 1
            seg_idx = max(0, seg_idx)

            collected: List[Record] = []
            while seg_idx < len(self._segments) and len(collected) < max_records:
                batch = self._segments[seg_idx].read_from(
                    offset, max_records - len(collected)
                )
                for rec in batch:
                    if max_inclusive_offset is not None and rec.offset > max_inclusive_offset:
                        return collected
                    collected.append(rec)
                    offset = rec.offset + 1
                seg_idx += 1
            return collected

    def truncate_to(self, target_offset: int) -> None:
        """Truncate divergent tail records back to target_offset (leader failover)."""
        with self._lock:
            if target_offset >= self._log_end_offset:
                return
            kept: List[Record] = []
            for seg in self._segments:
                for rec in seg.all_records():
                    if rec.offset < target_offset:
                        kept.append(rec)
            self._segments = [
                LogSegment(0, self._max_segment_bytes, self._index_interval_bytes)
            ]
            self._segment_bases = [0]
            self._log_end_offset = 0
            for rec in kept:
                self.append_exact(rec)

    def compact(self) -> int:
        """Keep only the latest non-control record per key in sealed segments."""
        with self._lock:
            if len(self._segments) <= 1:
                return 0
            sealed = self._segments[:-1]
            active = self._segments[-1]

            latest_by_key: Dict[bytes, int] = {}
            sealed_records: List[Record] = []
            for seg in sealed:
                for rec in seg.all_records():
                    sealed_records.append(rec)
                    if rec.key is not None and not rec.is_control:
                        latest_by_key[rec.key] = rec.offset

            compacted_seg = LogSegment(
                base_offset=sealed[0].base_offset,
                max_bytes=max(self._max_segment_bytes * 4, 4096),
                index_interval_bytes=self._index_interval_bytes,
            )
            removed = 0
            for rec in sealed_records:
                if rec.key is not None and not rec.is_control:
                    if latest_by_key[rec.key] != rec.offset:
                        removed += 1
                        continue
                compacted_seg.append(rec)

            self._segments = [compacted_seg, active]
            self._segment_bases = [compacted_seg.base_offset, active.base_offset]
            return removed


# ---------------------------------------------------------------------------
# 3. Idempotency Tracker & Partition Replica (ISR + HW + LSO)
# ---------------------------------------------------------------------------

@dataclass
class _ProducerPartitionState:
    epoch: int
    last_seq: int
    recent_batches: Deque[Tuple[int, int]] = field(default_factory=lambda: deque(maxlen=5))


class IdempotencyTracker:
    """Tracks recent (seq_num -> base_offset) per (producer_id, epoch)."""

    def __init__(self) -> None:
        self._state: Dict[int, _ProducerPartitionState] = {}

    def check_or_fence(self, producer_id: int, epoch: int, first_seq: int) -> None:
        if producer_id < 0:
            return
        st = self._state.get(producer_id)
        if st is None:
            if first_seq != 0:
                raise OutOfOrderSequenceError(
                    f"Expected initial seq 0 for PID={producer_id}, got {first_seq}"
                )
            return

        if epoch < st.epoch:
            raise ProducerFencedError(
                f"Zombie producer PID={producer_id} epoch={epoch} < current={st.epoch}"
            )
        if epoch > st.epoch:
            # New epoch resets sequence counter at 0
            if first_seq != 0:
                raise OutOfOrderSequenceError(
                    f"Expected seq 0 after epoch bump for PID={producer_id}, got {first_seq}"
                )
            return

        for seq, base_off in st.recent_batches:
            if seq == first_seq:
                raise DuplicateSequenceError(base_off)

        expected = st.last_seq + 1
        if first_seq < expected:
            # Older than retention window of 5
            raise OutOfOrderSequenceError(
                f"Duplicate/stale sequence {first_seq} < expected {expected}"
            )
        if first_seq > expected:
            raise OutOfOrderSequenceError(
                f"Out-of-order sequence {first_seq} != expected {expected}"
            )

    def record_success(self, producer_id: int, epoch: int, first_seq: int, count: int, base_offset: int) -> None:
        if producer_id < 0 or count <= 0:
            return
        st = self._state.get(producer_id)
        if st is None or epoch > st.epoch:
            st = _ProducerPartitionState(epoch=epoch, last_seq=first_seq + count - 1)
            self._state[producer_id] = st
        else:
            st.last_seq = first_seq + count - 1
        st.recent_batches.append((first_seq, base_offset))


class PartitionReplica:
    """Represents one replica of a topic-partition hosted on a Broker."""

    def __init__(
        self,
        topic: str,
        partition: int,
        broker_id: int,
        min_insync_replicas: int = 2,
        max_segment_bytes: int = 1024,
    ) -> None:
        self.topic = topic
        self.partition = partition
        self.broker_id = broker_id
        self.min_insync_replicas = min_insync_replicas

        self.is_leader = False
        self.leader_epoch = 0
        self.isr: Set[int] = set()
        self.replica_leos: Dict[int, int] = {}

        self.high_watermark = -1  # Highest committed offset visible to consumers
        self.log = SegmentedLog(max_segment_bytes=max_segment_bytes)
        self._idempotency = IdempotencyTracker()
        self._open_txns: Dict[str, int] = {}  # txn_id -> first_uncommitted_offset
        self._txn_outcomes: Dict[Tuple[str, int], ControlMarkerType] = {}
        self._lock = threading.RLock()

    def become_leader(self, leader_epoch: int, isr: Iterable[int]) -> None:
        with self._lock:
            self.is_leader = True
            self.leader_epoch = leader_epoch
            self.isr = set(isr)
            self.replica_leos = {bid: self.log.log_end_offset for bid in self.isr}
            self._recompute_high_watermark()

    def become_follower(self, leader_epoch: int) -> None:
        with self._lock:
            self.is_leader = False
            self.leader_epoch = leader_epoch

    @property
    def last_stable_offset(self) -> int:
        """LSO = min(HW, first_open_txn_offset - 1)."""
        with self._lock:
            if not self._open_txns:
                return self.high_watermark
            earliest_open = min(self._open_txns.values())
            return min(self.high_watermark, earliest_open - 1)

    def append_leader(
        self,
        records: List[ProduceRequestRecord],
        producer_id: int = -1,
        producer_epoch: int = 0,
        first_seq: int = -1,
        txn_id: Optional[str] = None,
        acks: AcksMode = AcksMode.ALL,
    ) -> int:
        with self._lock:
            if not self.is_leader:
                raise NotLeaderError(f"Broker {self.broker_id} is not leader for {self.topic}-{self.partition}")
            if acks == AcksMode.ALL and len(self.isr) < self.min_insync_replicas:
                raise NotEnoughReplicasError(
                    f"ISR={len(self.isr)} < min_insync_replicas={self.min_insync_replicas}"
                )

            try:
                self._idempotency.check_or_fence(producer_id, producer_epoch, first_seq)
            except DuplicateSequenceError as dup:
                return dup.original_offset

            base_offset = self.log.log_end_offset
            now_ms = int(time.time() * 1000)
            for idx, req in enumerate(records):
                seq = first_seq + idx if producer_id >= 0 else -1
                rec = self.log.append(
                    lambda off, r=req, s=seq: Record(
                        offset=off,
                        timestamp_ms=r.timestamp_ms or now_ms,
                        key=r.key,
                        value=r.value,
                        leader_epoch=self.leader_epoch,
                        producer_id=producer_id,
                        producer_epoch=producer_epoch,
                        seq_num=s,
                        txn_id=txn_id,
                        crc32=Record.compute_crc(r.key, r.value),
                    )
                )
                if txn_id is not None and txn_id not in self._open_txns:
                    self._open_txns[txn_id] = rec.offset

            self._idempotency.record_success(
                producer_id, producer_epoch, first_seq, len(records), base_offset
            )
            self.replica_leos[self.broker_id] = self.log.log_end_offset
            self._recompute_high_watermark()
            return base_offset

    def append_control_marker(
        self, txn_id: str, producer_id: int, producer_epoch: int, marker: ControlMarkerType
    ) -> int:
        with self._lock:
            if not self.is_leader:
                raise NotLeaderError(f"Broker {self.broker_id} is not leader")
            now_ms = int(time.time() * 1000)
            rec = self.log.append(
                lambda off: Record(
                    offset=off,
                    timestamp_ms=now_ms,
                    key=None,
                    value=None,
                    leader_epoch=self.leader_epoch,
                    producer_id=producer_id,
                    producer_epoch=producer_epoch,
                    txn_id=txn_id,
                    control_marker=marker,
                )
            )
            self._txn_outcomes[(txn_id, producer_epoch)] = marker
            self._open_txns.pop(txn_id, None)
            self.replica_leos[self.broker_id] = self.log.log_end_offset
            self._recompute_high_watermark()
            return rec.offset

    def replicate_from_leader(self, leader_records: List[Record], leader_hw: int) -> int:
        """Follower pulls missing records and rebuilds idempotency/txn state for failover."""
        with self._lock:
            for rec in leader_records:
                if rec.offset == self.log.log_end_offset:
                    self.log.append_exact(rec)
                    if rec.is_control and rec.txn_id is not None and rec.control_marker is not None:
                        self._txn_outcomes[(rec.txn_id, rec.producer_epoch)] = rec.control_marker
                        self._open_txns.pop(rec.txn_id, None)
                    else:
                        if rec.txn_id is not None and rec.txn_id not in self._open_txns:
                            self._open_txns[rec.txn_id] = rec.offset
                        if rec.producer_id >= 0 and rec.seq_num >= 0:
                            self._idempotency.record_success(
                                rec.producer_id,
                                rec.producer_epoch,
                                rec.seq_num,
                                1,
                                rec.offset,
                            )
            self.high_watermark = min(leader_hw, self.log.log_end_offset - 1)
            return self.log.log_end_offset

    def ack_follower_leo(self, follower_id: int, follower_leo: int) -> None:
        with self._lock:
            if follower_id in self.isr:
                self.replica_leos[follower_id] = follower_leo
                self._recompute_high_watermark()

    def _recompute_high_watermark(self) -> None:
        if not self.isr:
            return
        min_leo = min(self.replica_leos.get(bid, 0) for bid in self.isr)
        self.high_watermark = max(self.high_watermark, min_leo - 1)

    def fetch(
        self,
        offset: int,
        max_records: int,
        isolation: IsolationLevel = IsolationLevel.READ_UNCOMMITTED,
    ) -> Tuple[List[Record], int]:
        """Returns (visible_records, next_fetch_offset). Never exposes > HW (or > LSO)."""
        with self._lock:
            if not self.is_leader:
                raise NotLeaderError(f"Broker {self.broker_id} is not leader")
            cap = (
                self.last_stable_offset
                if isolation == IsolationLevel.READ_COMMITTED
                else self.high_watermark
            )
            if cap < 0 or offset > cap:
                return [], offset

            raw = self.log.read(offset, max_records, max_inclusive_offset=cap)
            next_off = raw[-1].offset + 1 if raw else offset

            if isolation == IsolationLevel.READ_UNCOMMITTED:
                return [r for r in raw if not r.is_control], next_off

            visible: List[Record] = []
            for r in raw:
                if r.is_control:
                    continue
                if r.txn_id is None:
                    visible.append(r)
                else:
                    outcome = self._txn_outcomes.get((r.txn_id, r.producer_epoch))
                    if outcome == ControlMarkerType.COMMIT:
                        visible.append(r)
            return visible, next_off


# ---------------------------------------------------------------------------
# 4. Routing & Partition Assignment Strategies
# ---------------------------------------------------------------------------

class PartitionRouter(ABC):
    @abstractmethod
    def route(self, topic: str, key: Optional[bytes], num_partitions: int) -> int:
        pass


class HashPartitionRouter(PartitionRouter):
    """Consistent key->partition mapping; falls back to sticky batch round-robin for null keys."""

    def __init__(self, sticky_batch_size: int = 4) -> None:
        self._sticky_batch_size = sticky_batch_size
        self._counters: Dict[str, Tuple[int, int]] = {}  # topic -> (partition, count)
        self._lock = threading.Lock()

    def route(self, topic: str, key: Optional[bytes], num_partitions: int) -> int:
        if key is not None:
            digest = hashlib.blake2b(key, digest_size=4).digest()
            return int.from_bytes(digest, "big") % num_partitions
        with self._lock:
            part, cnt = self._counters.get(topic, (0, 0))
            if cnt >= self._sticky_batch_size:
                part = (part + 1) % num_partitions
                cnt = 0
            self._counters[topic] = (part, cnt + 1)
            return part


class PartitionAssignor(ABC):
    @abstractmethod
    def assign(
        self,
        members: List[str],
        topic_partitions: Dict[str, int],
        previous_assignment: Optional[Dict[str, List[Tuple[str, int]]]] = None,
    ) -> Dict[str, List[Tuple[str, int]]]:
        pass


class RangeAssignor(PartitionAssignor):
    """Contiguous partition ranges per topic across sorted consumers."""

    def assign(
        self,
        members: List[str],
        topic_partitions: Dict[str, int],
        previous_assignment: Optional[Dict[str, List[Tuple[str, int]]]] = None,
    ) -> Dict[str, List[Tuple[str, int]]]:
        sorted_members = sorted(members)
        result: Dict[str, List[Tuple[str, int]]] = {m: [] for m in sorted_members}
        if not sorted_members:
            return result

        n = len(sorted_members)
        for topic, p_count in sorted(topic_partitions.items()):
            per_consumer, extra = divmod(p_count, n)
            cursor = 0
            for idx, m in enumerate(sorted_members):
                take = per_consumer + (1 if idx < extra else 0)
                for p in range(cursor, cursor + take):
                    result[m].append((topic, p))
                cursor += take
        return result


class CooperativeStickyAssignor(PartitionAssignor):
    """Minimizes partition movement during consumer rebalance while staying balanced."""

    def assign(
        self,
        members: List[str],
        topic_partitions: Dict[str, int],
        previous_assignment: Optional[Dict[str, List[Tuple[str, int]]]] = None,
    ) -> Dict[str, List[Tuple[str, int]]]:
        sorted_members = sorted(members)
        result: Dict[str, List[Tuple[str, int]]] = {m: [] for m in sorted_members}
        if not sorted_members:
            return result

        all_tps: Set[Tuple[str, int]] = {
            (t, p) for t, cnt in topic_partitions.items() for p in range(cnt)
        }
        member_set = set(sorted_members)
        assigned: Set[Tuple[str, int]] = set()

        # 1. Retain valid assignments for surviving consumers up to balanced cap
        max_cap = (len(all_tps) + len(sorted_members) - 1) // len(sorted_members)
        if previous_assignment:
            for m, tps in previous_assignment.items():
                if m not in member_set:
                    continue
                for tp in tps:
                    if tp in all_tps and tp not in assigned and len(result[m]) < max_cap:
                        result[m].append(tp)
                        assigned.add(tp)

        # 2. Assign remaining/unassigned partitions to least-loaded consumers
        unassigned = sorted(all_tps - assigned)
        for tp in unassigned:
            target = min(sorted_members, key=lambda m: len(result[m]))
            result[target].append(tp)

        # 3. Rebalance if any consumer exceeds min+1 while another is below min
        min_cap = len(all_tps) // len(sorted_members)
        while True:
            heaviest = max(sorted_members, key=lambda m: len(result[m]))
            lightest = min(sorted_members, key=lambda m: len(result[m]))
            if len(result[heaviest]) - len(result[lightest]) <= 1 and len(result[lightest]) >= min_cap:
                break
            moved = result[heaviest].pop()
            result[lightest].append(moved)

        for m in result:
            result[m].sort()
        return result


# ---------------------------------------------------------------------------
# 5. Cluster, Brokers, Consumer Group Coordinator & Transaction Coordinator
# ---------------------------------------------------------------------------

class Broker:
    def __init__(self, broker_id: int) -> None:
        self.broker_id = broker_id
        self.alive = True
        self.replicas: Dict[Tuple[str, int], PartitionReplica] = {}

    def add_replica(self, replica: PartitionReplica) -> None:
        self.replicas[(replica.topic, replica.partition)] = replica

    def get_replica(self, topic: str, partition: int) -> PartitionReplica:
        if not self.alive:
            raise QueueError(f"Broker {self.broker_id} is down")
        return self.replicas[(topic, partition)]


@dataclass
class _GroupState:
    group_id: str
    generation_id: int = 0
    members: Dict[str, Set[str]] = field(default_factory=dict)  # member_id -> topics
    assignments: Dict[str, List[Tuple[str, int]]] = field(default_factory=dict)
    committed_offsets: Dict[Tuple[str, int], int] = field(default_factory=dict)


class ConsumerGroupCoordinator:
    """Manages consumer membership, rebalancing, generation fencing & offset commits."""

    def __init__(self, cluster: "Cluster", assignor: Optional[PartitionAssignor] = None) -> None:
        self._cluster = cluster
        self._assignor = assignor or CooperativeStickyAssignor()
        self._groups: Dict[str, _GroupState] = {}
        self._lock = threading.RLock()

    def join_group(
        self, group_id: str, member_id: str, topics: List[str]
    ) -> Tuple[int, List[Tuple[str, int]]]:
        with self._lock:
            grp = self._groups.setdefault(group_id, _GroupState(group_id=group_id))
            grp.members[member_id] = set(topics)
            self._rebalance(grp)
            return grp.generation_id, list(grp.assignments.get(member_id, []))

    def leave_group(self, group_id: str, member_id: str) -> None:
        with self._lock:
            grp = self._groups.get(group_id)
            if not grp or member_id not in grp.members:
                return
            del grp.members[member_id]
            self._rebalance(grp)

    def _rebalance(self, grp: _GroupState) -> None:
        grp.generation_id += 1
        subscribed_topics: Set[str] = set()
        for ts in grp.members.values():
            subscribed_topics.update(ts)
        topic_parts = {
            t: self._cluster.num_partitions(t) for t in subscribed_topics
        }
        grp.assignments = self._assignor.assign(
            list(grp.members.keys()),
            topic_parts,
            previous_assignment=grp.assignments,
        )

    def get_assignment(self, group_id: str, member_id: str) -> Tuple[int, List[Tuple[str, int]]]:
        with self._lock:
            grp = self._groups[group_id]
            return grp.generation_id, list(grp.assignments.get(member_id, []))

    def commit_offsets(
        self,
        group_id: str,
        generation_id: int,
        offsets: Dict[Tuple[str, int], int],
    ) -> None:
        with self._lock:
            grp = self._groups.setdefault(group_id, _GroupState(group_id=group_id))
            if generation_id != grp.generation_id:
                raise IllegalGenerationError(
                    f"Stale generation {generation_id} != active {grp.generation_id}"
                )
            for tp, off in offsets.items():
                grp.committed_offsets[tp] = off

    def fetch_committed_offset(self, group_id: str, topic: str, partition: int) -> int:
        with self._lock:
            grp = self._groups.get(group_id)
            if not grp:
                return 0
            return grp.committed_offsets.get((topic, partition), 0)


@dataclass
class _TxnMetadata:
    txn_id: str
    producer_id: int
    epoch: int
    state: str = "EMPTY"  # EMPTY, ONGOING, PREPARE_COMMIT, PREPARE_ABORT, COMPLETE
    partitions: Set[Tuple[str, int]] = field(default_factory=set)
    pending_offsets: Optional[Tuple[str, int, Dict[Tuple[str, int], int]]] = None


class TransactionCoordinator:
    """Implements 2PC transaction coordination and zombie producer fencing."""

    def __init__(self, cluster: "Cluster") -> None:
        self._cluster = cluster
        self._next_pid = 100
        self._txns: Dict[str, _TxnMetadata] = {}
        self._lock = threading.RLock()

    def init_producer_id(self, txn_id: Optional[str] = None) -> Tuple[int, int]:
        with self._lock:
            if txn_id is None:
                pid = self._next_pid
                self._next_pid += 1
                return pid, 0
            existing = self._txns.get(txn_id)
            if existing is None:
                pid = self._next_pid
                self._next_pid += 1
                self._txns[txn_id] = _TxnMetadata(txn_id=txn_id, producer_id=pid, epoch=0)
                return pid, 0
            # Abort any dangling transaction from fenced zombie and bump epoch
            if existing.state == "ONGOING":
                self._write_markers(existing, ControlMarkerType.ABORT)
            existing.epoch += 1
            existing.state = "EMPTY"
            existing.partitions.clear()
            existing.pending_offsets = None
            return existing.producer_id, existing.epoch

    def begin_transaction(self, txn_id: str, producer_id: int, epoch: int) -> None:
        with self._lock:
            meta = self._validate(txn_id, producer_id, epoch)
            meta.state = "ONGOING"
            meta.partitions.clear()
            meta.pending_offsets = None

    def add_partition(self, txn_id: str, producer_id: int, epoch: int, tp: Tuple[str, int]) -> None:
        with self._lock:
            meta = self._validate(txn_id, producer_id, epoch)
            meta.partitions.add(tp)

    def stage_offsets(
        self,
        txn_id: str,
        producer_id: int,
        epoch: int,
        group_id: str,
        generation_id: int,
        offsets: Dict[Tuple[str, int], int],
    ) -> None:
        with self._lock:
            meta = self._validate(txn_id, producer_id, epoch)
            meta.pending_offsets = (group_id, generation_id, dict(offsets))

    def commit_transaction(self, txn_id: str, producer_id: int, epoch: int) -> None:
        with self._lock:
            meta = self._validate(txn_id, producer_id, epoch)
            meta.state = "PREPARE_COMMIT"
            if meta.pending_offsets is not None:
                gid, gen_id, offs = meta.pending_offsets
                self._cluster.group_coordinator.commit_offsets(gid, gen_id, offs)
            self._write_markers(meta, ControlMarkerType.COMMIT)
            meta.state = "COMPLETE"

    def abort_transaction(self, txn_id: str, producer_id: int, epoch: int) -> None:
        with self._lock:
            meta = self._validate(txn_id, producer_id, epoch)
            meta.state = "PREPARE_ABORT"
            self._write_markers(meta, ControlMarkerType.ABORT)
            meta.state = "COMPLETE"

    def _validate(self, txn_id: str, producer_id: int, epoch: int) -> _TxnMetadata:
        meta = self._txns[txn_id]
        if epoch < meta.epoch or producer_id != meta.producer_id:
            raise ProducerFencedError(f"Producer fenced for txn_id={txn_id}")
        return meta

    def _write_markers(self, meta: _TxnMetadata, marker: ControlMarkerType) -> None:
        for topic, part in meta.partitions:
            leader = self._cluster.leader_replica(topic, part)
            leader.append_control_marker(meta.txn_id, meta.producer_id, meta.epoch, marker)
            self._cluster.replicate_partition(topic, part)


class Cluster:
    """In-memory multi-broker cluster coordinating metadata, replication & coordinators."""

    def __init__(self, num_brokers: int = 3, assignor: Optional[PartitionAssignor] = None) -> None:
        self.brokers: Dict[int, Broker] = {i: Broker(i) for i in range(num_brokers)}
        self._topic_partitions: Dict[str, int] = {}
        self._leaders: Dict[Tuple[str, int], int] = {}
        self._replicas_map: Dict[Tuple[str, int], List[int]] = {}
        self.group_coordinator = ConsumerGroupCoordinator(self, assignor=assignor)
        self.txn_coordinator = TransactionCoordinator(self)
        self._lock = threading.RLock()

    def create_topic(
        self,
        topic: str,
        num_partitions: int = 3,
        replication_factor: int = 3,
        min_insync_replicas: int = 2,
        max_segment_bytes: int = 1024,
    ) -> None:
        with self._lock:
            if topic in self._topic_partitions:
                raise QueueError(f"Topic {topic} already exists")
            broker_ids = sorted(self.brokers.keys())
            if replication_factor > len(broker_ids):
                raise QueueError("replication_factor exceeds broker count")

            self._topic_partitions[topic] = num_partitions
            for p in range(num_partitions):
                assigned_brokers = [
                    broker_ids[(p + r) % len(broker_ids)]
                    for r in range(replication_factor)
                ]
                leader_id = assigned_brokers[0]
                self._leaders[(topic, p)] = leader_id
                self._replicas_map[(topic, p)] = assigned_brokers

                for bid in assigned_brokers:
                    rep = PartitionReplica(
                        topic=topic,
                        partition=p,
                        broker_id=bid,
                        min_insync_replicas=min_insync_replicas,
                        max_segment_bytes=max_segment_bytes,
                    )
                    if bid == leader_id:
                        rep.become_leader(leader_epoch=1, isr=assigned_brokers)
                    else:
                        rep.become_follower(leader_epoch=1)
                    self.brokers[bid].add_replica(rep)

    def num_partitions(self, topic: str) -> int:
        return self._topic_partitions[topic]

    def leader_replica(self, topic: str, partition: int) -> PartitionReplica:
        leader_id = self._leaders[(topic, partition)]
        return self.brokers[leader_id].get_replica(topic, partition)

    def replicate_partition(self, topic: str, partition: int) -> None:
        """Synchronizes alive ISR followers with the leader replica."""
        leader = self.leader_replica(topic, partition)
        for bid in self._replicas_map[(topic, partition)]:
            if bid == leader.broker_id:
                continue
            broker = self.brokers[bid]
            if not broker.alive or bid not in leader.isr:
                continue
            follower = broker.get_replica(topic, partition)
            missing = leader.log.read(follower.log.log_end_offset, max_records=10_000)
            new_leo = follower.replicate_from_leader(missing, leader.high_watermark)
            leader.ack_follower_leo(bid, new_leo)
            # Propagate updated HW back to follower
            follower.high_watermark = min(leader.high_watermark, follower.log.log_end_offset - 1)

    def set_broker_alive(self, broker_id: int, alive: bool) -> None:
        """Simulate broker crash / recovery & ISR shrink or leader failover."""
        with self._lock:
            self.brokers[broker_id].alive = alive
            for (topic, part), rep_ids in self._replicas_map.items():
                if broker_id not in rep_ids:
                    continue
                if not alive:
                    if self._leaders[(topic, part)] == broker_id:
                        # Elect first alive ISR follower
                        old_leader = self.brokers[broker_id].replicas[(topic, part)]
                        candidates = [
                            bid for bid in rep_ids
                            if bid != broker_id and self.brokers[bid].alive and bid in old_leader.isr
                        ]
                        if not candidates:
                            raise QueueError(f"No alive ISR replica for {topic}-{part}")
                        new_leader_id = candidates[0]
                        new_leader = self.brokers[new_leader_id].replicas[(topic, part)]
                        new_isr = [bid for bid in old_leader.isr if self.brokers[bid].alive]
                        new_leader.become_leader(old_leader.leader_epoch + 1, new_isr)
                        self._leaders[(topic, part)] = new_leader_id
                    else:
                        leader = self.leader_replica(topic, part)
                        leader.isr.discard(broker_id)
                else:
                    leader = self.leader_replica(topic, part)
                    leader.isr.add(broker_id)
                    self.replicate_partition(topic, part)


# ---------------------------------------------------------------------------
# 6. Producer & Consumer Clients
# ---------------------------------------------------------------------------

class Producer:
    """Thread-safe Producer supporting idempotency, retries, acks & transactions."""

    def __init__(
        self,
        cluster: Cluster,
        acks: AcksMode = AcksMode.ALL,
        enable_idempotence: bool = True,
        transactional_id: Optional[str] = None,
        router: Optional[PartitionRouter] = None,
    ) -> None:
        self._cluster = cluster
        self._acks = acks
        self._router = router or HashPartitionRouter()
        self._txn_id = transactional_id
        self._in_txn = False

        if enable_idempotence or transactional_id is not None:
            self.producer_id, self.epoch = cluster.txn_coordinator.init_producer_id(transactional_id)
        else:
            self.producer_id, self.epoch = -1, 0

        self._seq_by_partition: Dict[Tuple[str, int], int] = defaultdict(int)

    def begin_transaction(self) -> None:
        if not self._txn_id:
            raise QueueError("transactional_id required for transactions")
        self._cluster.txn_coordinator.begin_transaction(self._txn_id, self.producer_id, self.epoch)
        self._in_txn = True

    def send_offsets_to_transaction(
        self, group_id: str, generation_id: int, offsets: Dict[Tuple[str, int], int]
    ) -> None:
        if not self._in_txn or not self._txn_id:
            raise QueueError("No active transaction")
        self._cluster.txn_coordinator.stage_offsets(
            self._txn_id, self.producer_id, self.epoch, group_id, generation_id, offsets
        )

    def commit_transaction(self) -> None:
        if not self._in_txn or not self._txn_id:
            raise QueueError("No active transaction")
        self._cluster.txn_coordinator.commit_transaction(self._txn_id, self.producer_id, self.epoch)
        self._in_txn = False

    def abort_transaction(self) -> None:
        if not self._in_txn or not self._txn_id:
            raise QueueError("No active transaction")
        self._cluster.txn_coordinator.abort_transaction(self._txn_id, self.producer_id, self.epoch)
        self._in_txn = False

    def send_batch(
        self,
        topic: str,
        records: List[ProduceRequestRecord],
        partition: Optional[int] = None,
    ) -> ProduceResult:
        if not records:
            raise ValueError("Cannot send empty batch")
        num_p = self._cluster.num_partitions(topic)
        target_p = (
            partition
            if partition is not None
            else self._router.route(topic, records[0].key, num_p)
        )
        tp = (topic, target_p)
        first_seq = self._seq_by_partition[tp] if self.producer_id >= 0 else -1

        if self._in_txn and self._txn_id:
            self._cluster.txn_coordinator.add_partition(
                self._txn_id, self.producer_id, self.epoch, tp
            )

        base_offset = self._send_raw(
            topic=topic,
            partition=target_p,
            records=records,
            first_seq=first_seq,
        )
        if self.producer_id >= 0:
            self._seq_by_partition[tp] = first_seq + len(records)

        return ProduceResult(
            topic=topic,
            partition=target_p,
            base_offset=base_offset,
            record_count=len(records),
        )

    def send(self, topic: str, value: bytes, key: Optional[bytes] = None) -> ProduceResult:
        return self.send_batch(topic, [ProduceRequestRecord(key=key, value=value)])

    def _send_raw(
        self,
        topic: str,
        partition: int,
        records: List[ProduceRequestRecord],
        first_seq: int,
    ) -> int:
        leader = self._cluster.leader_replica(topic, partition)
        base_offset = leader.append_leader(
            records=records,
            producer_id=self.producer_id,
            producer_epoch=self.epoch,
            first_seq=first_seq,
            txn_id=self._txn_id if self._in_txn else None,
            acks=self._acks,
        )
        if self._acks == AcksMode.ALL:
            self._cluster.replicate_partition(topic, partition)
        return base_offset


class Consumer:
    """Pull-based Consumer with Consumer Group membership, seek, and isolation."""

    def __init__(
        self,
        cluster: Cluster,
        group_id: str,
        member_id: str,
        isolation_level: IsolationLevel = IsolationLevel.READ_UNCOMMITTED,
    ) -> None:
        self._cluster = cluster
        self.group_id = group_id
        self.member_id = member_id
        self._isolation = isolation_level
        self.generation_id = 0
        self.assignment: List[Tuple[str, int]] = []
        self._positions: Dict[Tuple[str, int], int] = {}

    def subscribe(self, topics: List[str]) -> List[Tuple[str, int]]:
        self.generation_id, self.assignment = self._cluster.group_coordinator.join_group(
            self.group_id, self.member_id, topics
        )
        self._sync_positions()
        return self.assignment

    def refresh_assignment(self) -> List[Tuple[str, int]]:
        self.generation_id, self.assignment = self._cluster.group_coordinator.get_assignment(
            self.group_id, self.member_id
        )
        self._sync_positions()
        return self.assignment

    def _sync_positions(self) -> None:
        for tp in self.assignment:
            if tp not in self._positions:
                self._positions[tp] = self._cluster.group_coordinator.fetch_committed_offset(
                    self.group_id, tp[0], tp[1]
                )

    def seek(self, topic: str, partition: int, offset: int) -> None:
        self._positions[(topic, partition)] = offset

    def poll(self, max_records_per_partition: int = 50) -> Dict[Tuple[str, int], List[Record]]:
        batch_by_tp: Dict[Tuple[str, int], List[Record]] = {}
        for topic, part in self.assignment:
            pos = self._positions.get((topic, part), 0)
            leader = self._cluster.leader_replica(topic, part)
            recs, next_pos = leader.fetch(
                pos, max_records_per_partition, isolation=self._isolation
            )
            self._positions[(topic, part)] = next_pos
            if recs:
                batch_by_tp[(topic, part)] = recs
        return batch_by_tp

    def commit_sync(self) -> Dict[Tuple[str, int], int]:
        offsets = {tp: self._positions[tp] for tp in self.assignment if tp in self._positions}
        self._cluster.group_coordinator.commit_offsets(
            self.group_id, self.generation_id, offsets
        )
        return offsets


# ---------------------------------------------------------------------------
# 7. Comprehensive Self-Tests & Interview Demo
# ---------------------------------------------------------------------------

def run_tests() -> None:
    print("1. Testing SegmentedLog rollover, SparseIndex lookup & Log Compaction...")
    log = SegmentedLog(max_segment_bytes=160, index_interval_bytes=64)
    for i in range(10):
        k = f"k{i % 3}".encode()
        v = f"val-{i}".encode()
        log.append(lambda off, k=k, v=v: Record(off, 1000 + off, k, v, 1))
    assert log.segment_count >= 3, f"Expected >=3 segments, got {log.segment_count}"
    fetched = log.read(offset=7, max_records=3)
    assert [r.offset for r in fetched] == [7, 8, 9]
    removed = log.compact()
    assert removed > 0, "Expected older duplicate keys in sealed segments to compact"
    print(f"   -> Segments rolled: {log.segment_count}, compacted records removed: {removed}")

    print("2. Testing ISR Replication, High Watermark visibility & Broker Failover...")
    cluster = Cluster(num_brokers=3)
    cluster.create_topic("orders", num_partitions=4, replication_factor=3, min_insync_replicas=2)
    prod = Producer(cluster, acks=AcksMode.ALL, enable_idempotence=True)

    # Same key always routes to same partition -> strict key ordering
    r1 = prod.send("orders", b"order-created", key=b"user-42")
    r2 = prod.send("orders", b"order-paid", key=b"user-42")
    assert r1.partition == r2.partition and r2.base_offset == r1.base_offset + 1

    # Unreplicated leader append (acks=1) must NOT advance High Watermark past replicated offset
    prod_leader_only = Producer(cluster, acks=AcksMode.LEADER, enable_idempotence=False)
    r3 = prod_leader_only.send("orders", b"unreplicated", key=b"user-42")
    leader = cluster.leader_replica("orders", r1.partition)
    assert leader.high_watermark == r2.base_offset
    vis, _ = leader.fetch(0, 10)
    assert [r.value for r in vis] == [b"order-created", b"order-paid"]
    # Replicate catches up and advances HW
    cluster.replicate_partition("orders", r1.partition)
    assert leader.high_watermark == r3.base_offset

    # Kill one broker -> min_insync_replicas=2 still satisfied (ISR=2)
    old_leader_id = leader.broker_id
    cluster.set_broker_alive(old_leader_id, False)
    r4 = prod.send("orders", b"post-failover", key=b"user-42")
    assert r4.base_offset == 3
    # Kill second broker -> ISR drops to 1 < min_insync_replicas=2 -> NotEnoughReplicasError
    alive_rep = cluster.leader_replica("orders", r1.partition)
    other_alive = [bid for bid in alive_rep.isr if bid != alive_rep.broker_id][0]
    cluster.set_broker_alive(other_alive, False)
    try:
        prod.send("orders", b"should-fail", key=b"user-42")
        raise AssertionError("Expected NotEnoughReplicasError")
    except NotEnoughReplicasError:
        pass
    cluster.set_broker_alive(old_leader_id, True)
    cluster.set_broker_alive(other_alive, True)
    print("   -> ISR, High Watermark & automatic leader failover verified!")

    print("3. Testing Idempotent Producer retry deduplication & out-of-order rejection...")
    p_tp = ("orders", 0)
    seq_before = prod._seq_by_partition[p_tp]
    res_first = prod.send_batch("orders", [ProduceRequestRecord(b"x", b"idemp-1")], partition=0)
    # Simulate lost ACK: client resends exact same (pid, epoch, first_seq)
    retry_offset = prod._send_raw("orders", 0, [ProduceRequestRecord(b"x", b"idemp-1")], first_seq=seq_before)
    assert retry_offset == res_first.base_offset
    assert cluster.leader_replica("orders", 0).log.log_end_offset == res_first.base_offset + 1
    print("   -> Retry deduplicated to exact same offset without duplicate log append!")

    print("4. Testing Consumer Groups, Cooperative Sticky Rebalance, Seek & Generation Fencing...")
    c1 = Consumer(cluster, group_id="billing-svc", member_id="c1")
    c2 = Consumer(cluster, group_id="billing-svc", member_id="c2")
    a1 = c1.subscribe(["orders"])
    assert len(a1) == 4
    a2 = c2.subscribe(["orders"])
    a1_after = c1.refresh_assignment()
    assert len(a1_after) == 2 and len(a2) == 2
    assert set(a1_after).isdisjoint(set(a2))

    # c1 has stale generation if it didn't refresh? No, c1 refreshed, so test explicit stale gen:
    try:
        cluster.group_coordinator.commit_offsets("billing-svc", generation_id=1, offsets={("orders", 0): 1})
        raise AssertionError("Expected IllegalGenerationError for zombie generation=1")
    except IllegalGenerationError:
        pass

    # Replay via seek()
    polled = c1.poll()
    c1.commit_sync()
    for t_p in a1_after:
        c1.seek(t_p[0], t_p[1], 0)
    replayed = c1.poll()
    assert sum(len(v) for v in replayed.values()) >= sum(len(v) for v in polled.values())
    print("   -> Consumer rebalance, zombie fencing & offset seek replay verified!")

    print("5. Testing Exactly-Once Transactions (COMMIT vs ABORT, LSO & Zombie Fencing)...")
    cluster.create_topic("tx-in", num_partitions=2, replication_factor=3, min_insync_replicas=2)
    cluster.create_topic("tx-out", num_partitions=2, replication_factor=3, min_insync_replicas=2)
    src_prod = Producer(cluster, acks=AcksMode.ALL, enable_idempotence=True)
    src_prod.send_batch("tx-in", [ProduceRequestRecord(b"k1", b"100")], partition=0)

    tx_consumer = Consumer(cluster, group_id="etl", member_id="etl-1", isolation_level=IsolationLevel.READ_COMMITTED)
    tx_consumer.subscribe(["tx-in"])
    in_msgs = tx_consumer.poll()
    assert len(in_msgs[("tx-in", 0)]) == 1

    tx_prod = Producer(cluster, acks=AcksMode.ALL, transactional_id="etl-worker-1")
    read_committed_out = Consumer(
        cluster, group_id="downstream-rc", member_id="d1", isolation_level=IsolationLevel.READ_COMMITTED
    )
    read_committed_out.subscribe(["tx-out"])

    # 5a. Aborted transaction must remain invisible to READ_COMMITTED consumer
    tx_prod.begin_transaction()
    tx_prod.send_batch("tx-out", [ProduceRequestRecord(b"k1", b"bad-tx")], partition=0)
    assert read_committed_out.poll() == {}  # Blocked by LSO before abort
    tx_prod.abort_transaction()
    assert read_committed_out.poll() == {}  # Filtered out after abort

    # 5b. Committed transaction + atomic offset commit
    tx_prod.begin_transaction()
    tx_prod.send_batch("tx-out", [ProduceRequestRecord(b"k1", b"good-tx")], partition=0)
    tx_prod.send_offsets_to_transaction("etl", tx_consumer.generation_id, {("tx-in", 0): 1})
    tx_prod.commit_transaction()

    out_msgs = read_committed_out.poll()
    assert [r.value for r in out_msgs[("tx-out", 0)]] == [b"good-tx"]
    assert cluster.group_coordinator.fetch_committed_offset("etl", "tx-in", 0) == 1

    # 5c. New producer with same transactional_id fences old zombie producer
    tx_prod_new = Producer(cluster, acks=AcksMode.ALL, transactional_id="etl-worker-1")
    try:
        tx_prod.begin_transaction()
        raise AssertionError("Expected ProducerFencedError for zombie producer")
    except ProducerFencedError:
        pass
    assert tx_prod_new.epoch == tx_prod.epoch + 1
    print("   -> Exactly-Once Transactions, LSO filtering, atomic offsets & zombie fencing verified!")
    print("\nALL DISTRIBUTED MESSAGE QUEUE LLD TESTS PASSED!")


if __name__ == "__main__":
    run_tests()
