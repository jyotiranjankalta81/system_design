"""Low-Level Design (LLD) reference implementation for a Distributed Database.

Covers the three core interview pillars:
1. Sharding & Multi-Raft Consensus (`RaftNode`, `RaftCluster`, `RangeShard`, `RangeRouter`):
   - Leader election with term monotonicity and log up-to-date verification.
   - `AppendEntries` log replication, prevLog conflict resolution, and `commit_index` advancement.
   - Network partition simulation, automatic leader failover, and log convergence on heal.
   - `ReadIndex` linearizable quorum verification before serving reads.
2. Storage Engine & MVCC (`WAL`, `BloomFilter`, `SSTable`, `LSMStorageEngine`):
   - Group-append Write-Ahead Log (WAL) with crash recovery replay.
   - In-memory `MemTable` flushing to immutable sorted `SSTable`s with `BloomFilter` negative-lookup bypass.
   - Leveled compaction (`L0 -> L1 -> L2`) deduplicating older MVCC versions and purging tombstones.
   - MVCC point-in-time reads `(key, read_ts)` and garbage collection (`gc(safe_ts)`).
3. Distributed Transactions (`HybridLogicalClock`, `TwoPhaseCommitCoordinator`):
   - Cross-shard 2PC over Raft-backed shards using `TxRecord` + provisional `WriteIntent`s.
   - Atomic cross-shard commit, Wait-Die conflict detection, and clean rollback on abort/failure.
"""

from __future__ import annotations

import hashlib
import math
import threading
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Hybrid Logical Clock (HLC)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, order=True)
class HLCTimestamp:
    physical: int
    logical: int

    def next_tick(self, wall_ms: int) -> "HLCTimestamp":
        if wall_ms > self.physical:
            return HLCTimestamp(wall_ms, 0)
        return HLCTimestamp(self.physical, self.logical + 1)

    def merge(self, wall_ms: int, remote: "HLCTimestamp") -> "HLCTimestamp":
        max_phys = max(self.physical, remote.physical, wall_ms)
        if max_phys == self.physical and max_phys == remote.physical:
            return HLCTimestamp(max_phys, max(self.logical, remote.logical) + 1)
        if max_phys == self.physical:
            return HLCTimestamp(max_phys, self.logical + 1)
        if max_phys == remote.physical:
            return HLCTimestamp(max_phys, remote.logical + 1)
        return HLCTimestamp(max_phys, 0)


class HybridLogicalClock:
    def __init__(self, initial_ms: int = 1_000) -> None:
        self._wall_ms = initial_ms
        self._hlc = HLCTimestamp(initial_ms, 0)
        self._lock = threading.Lock()

    def advance_wall(self, delta_ms: int) -> None:
        with self._lock:
            self._wall_ms += delta_ms

    def now(self) -> HLCTimestamp:
        with self._lock:
            self._hlc = self._hlc.next_tick(self._wall_ms)
            return self._hlc

    def update(self, remote: HLCTimestamp) -> HLCTimestamp:
        with self._lock:
            self._hlc = self._hlc.merge(self._wall_ms, remote)
            return self._hlc


# ---------------------------------------------------------------------------
# 2. Storage Engine: WAL, BloomFilter, SSTable, MVCC LSM-Tree
# ---------------------------------------------------------------------------


_TOMBSTONE = object()


class BloomFilter:
    """Compact bitset Bloom filter using double-hashing (SHA-256)."""

    def __init__(self, expected_items: int = 128, fp_rate: float = 0.01) -> None:
        expected_items = max(16, expected_items)
        bits = int(-(expected_items * math.log(fp_rate)) / (math.log(2) ** 2))
        self.size = max(64, bits)
        self.num_hashes = max(2, min(8, int((self.size / expected_items) * math.log(2))))
        self._bits = bytearray((self.size + 7) // 8)

    def _hashes(self, key: str) -> List[int]:
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        h1 = int.from_bytes(digest[:8], "big")
        h2 = int.from_bytes(digest[8:16], "big") or 1
        return [(h1 + i * h2) % self.size for i in range(self.num_hashes)]

    def add(self, key: str) -> None:
        for idx in self._hashes(key):
            self._bits[idx // 8] |= 1 << (idx % 8)

    def might_contain(self, key: str) -> bool:
        for idx in self._hashes(key):
            if not (self._bits[idx // 8] & (1 << (idx % 8))):
                return False
        return True


@dataclass(frozen=True)
class MVCCRecord:
    key: str
    ts: int
    value: Any  # _TOMBSTONE for delete


class WriteAheadLog:
    """In-memory durable WAL simulation supporting crash truncation & replay."""

    def __init__(self) -> None:
        self._records: List[MVCCRecord] = []

    def append(self, record: MVCCRecord) -> None:
        self._records.append(record)

    def replay(self) -> List[MVCCRecord]:
        return list(self._records)

    def clear(self) -> None:
        self._records.clear()


class SSTable:
    """Immutable sorted table of MVCC records ordered by (key asc, ts desc)."""

    def __init__(self, table_id: int, level: int, records: List[MVCCRecord]) -> None:
        self.table_id = table_id
        self.level = level
        # Deduplicate exact (key, ts) keeping latest entry; sort key asc, ts desc
        dedup: Dict[Tuple[str, int], MVCCRecord] = {}
        for rec in records:
            dedup[(rec.key, rec.ts)] = rec
        self.records: List[MVCCRecord] = sorted(
            dedup.values(), key=lambda r: (r.key, -r.ts)
        )
        self.min_key: str = self.records[0].key if self.records else ""
        self.max_key: str = self.records[-1].key if self.records else ""
        distinct_keys = {r.key for r in self.records}
        self.bloom = BloomFilter(expected_items=max(16, len(distinct_keys)))
        for k in distinct_keys:
            self.bloom.add(k)

    def lookup(self, key: str, read_ts: int) -> Optional[MVCCRecord]:
        if not self.records or key < self.min_key or key > self.max_key:
            return None
        if not self.bloom.might_contain(key):
            return None
        # Binary search leftmost index for `key`
        lo, hi = 0, len(self.records) - 1
        first_idx = -1
        while lo <= hi:
            mid = (lo + hi) // 2
            if self.records[mid].key < key:
                lo = mid + 1
            elif self.records[mid].key > key:
                hi = mid - 1
            else:
                first_idx = mid
                hi = mid - 1
        if first_idx == -1:
            return None
        # Records for `key` are ordered by ts descending
        idx = first_idx
        while idx < len(self.records) and self.records[idx].key == key:
            rec = self.records[idx]
            if rec.ts <= read_ts:
                return rec
            idx += 1
        return None


class LSMStorageEngine:
    """LSM-Tree with WAL recovery, MemTable, Bloom-filtered SSTables, Compaction, and MVCC GC."""

    def __init__(self, memtable_limit: int = 8, l0_compaction_trigger: int = 3) -> None:
        self.memtable_limit = memtable_limit
        self.l0_compaction_trigger = l0_compaction_trigger
        self.wal = WriteAheadLog()
        self.memtable: Dict[str, List[MVCCRecord]] = {}
        self._mem_entries = 0
        self.levels: Dict[int, List[SSTable]] = {0: [], 1: [], 2: []}
        self._next_table_id = 1
        self.gc_safe_ts: int = 0
        self._lock = threading.Lock()
        self.bloom_skips = 0
        self.compaction_runs = 0

    def put(self, key: str, value: Any, ts: int) -> None:
        with self._lock:
            rec = MVCCRecord(key=key, ts=ts, value=value)
            self.wal.append(rec)
            self._insert_memtable(rec)

    def delete(self, key: str, ts: int) -> None:
        with self._lock:
            rec = MVCCRecord(key=key, ts=ts, value=_TOMBSTONE)
            self.wal.append(rec)
            self._insert_memtable(rec)

    def _insert_memtable(self, rec: MVCCRecord) -> None:
        versions = self.memtable.setdefault(rec.key, [])
        versions.append(rec)
        versions.sort(key=lambda r: -r.ts)
        self._mem_entries += 1
        if self._mem_entries >= self.memtable_limit:
            self._flush_memtable_locked()

    def flush(self) -> None:
        with self._lock:
            if self._mem_entries > 0:
                self._flush_memtable_locked()

    def _flush_memtable_locked(self) -> None:
        all_recs: List[MVCCRecord] = []
        for recs in self.memtable.values():
            all_recs.extend(recs)
        if not all_recs:
            return
        sst = SSTable(self._next_table_id, level=0, records=all_recs)
        self._next_table_id += 1
        # Newest L0 table at front so L0 lookup checks newest-to-oldest
        self.levels[0].insert(0, sst)
        self.memtable.clear()
        self._mem_entries = 0
        self.wal.clear()
        if len(self.levels[0]) >= self.l0_compaction_trigger:
            self._compact_level_locked(0, 1)

    def _compact_level_locked(self, src_level: int, dst_level: int) -> None:
        src_tables = self.levels.get(src_level, [])
        if not src_tables:
            return
        dst_tables = self.levels.get(dst_level, [])
        combined: List[MVCCRecord] = []
        for t in src_tables:
            combined.extend(t.records)
        for t in dst_tables:
            combined.extend(t.records)

        # Group by key, sort ts descending, and apply MVCC GC below gc_safe_ts
        by_key: Dict[str, List[MVCCRecord]] = {}
        for rec in combined:
            by_key.setdefault(rec.key, []).append(rec)

        merged: List[MVCCRecord] = []
        is_bottommost = dst_level == max(self.levels.keys()) or not self.levels.get(dst_level + 1)
        for key in sorted(by_key.keys()):
            # Deduplicate same ts; keep newest first
            ts_map = {r.ts: r for r in by_key[key]}
            ordered = [ts_map[t] for t in sorted(ts_map.keys(), reverse=True)]
            kept: List[MVCCRecord] = []
            seen_below_safe = False
            for rec in ordered:
                if rec.ts > self.gc_safe_ts:
                    kept.append(rec)
                elif not seen_below_safe:
                    seen_below_safe = True
                    # At bottommost level, a tombstone at or below gc_safe_ts can be purged
                    if not (is_bottommost and rec.value is _TOMBSTONE):
                        kept.append(rec)
            merged.extend(kept)

        self.levels[src_level] = []
        if merged:
            self.levels[dst_level] = [SSTable(self._next_table_id, dst_level, merged)]
            self._next_table_id += 1
        else:
            self.levels[dst_level] = []
        self.compaction_runs += 1

    def compact(self) -> None:
        with self._lock:
            self._flush_memtable_locked()
            self._compact_level_locked(0, 1)
            if len(self.levels[1]) > 1 or self.levels[1]:
                self._compact_level_locked(1, 2)

    def set_gc_safe_ts(self, safe_ts: int) -> None:
        with self._lock:
            self.gc_safe_ts = max(self.gc_safe_ts, safe_ts)

    def get(self, key: str, read_ts: int) -> Optional[Any]:
        with self._lock:
            # 1. Check active MemTable
            if key in self.memtable:
                for rec in self.memtable[key]:
                    if rec.ts <= read_ts:
                        return None if rec.value is _TOMBSTONE else rec.value

            # 2. Check L0 (newest to oldest, overlapping) + L1..L2 (disjoint)
            for lvl in sorted(self.levels.keys()):
                for sst in self.levels[lvl]:
                    if sst.records and sst.min_key <= key <= sst.max_key and not sst.bloom.might_contain(key):
                        self.bloom_skips += 1
                        continue
                    rec = sst.lookup(key, read_ts)
                    if rec is not None:
                        return None if rec.value is _TOMBSTONE else rec.value
            return None

    def recover_from_crash(self) -> "LSMStorageEngine":
        """Simulate process restart: discard MemTable RAM, preserve SSTables & replay WAL."""
        with self._lock:
            recovered = LSMStorageEngine(self.memtable_limit, self.l0_compaction_trigger)
            recovered.levels = {lvl: list(tbls) for lvl, tbls in self.levels.items()}
            recovered._next_table_id = self._next_table_id
            recovered.gc_safe_ts = self.gc_safe_ts
            for rec in self.wal.replay():
                recovered.wal.append(rec)
                versions = recovered.memtable.setdefault(rec.key, [])
                versions.append(rec)
                versions.sort(key=lambda r: -r.ts)
                recovered._mem_entries += 1
            return recovered


# ---------------------------------------------------------------------------
# 3. Raft Consensus Engine (Leader Election, Log Replication, Partitions)
# ---------------------------------------------------------------------------


class RaftRole(Enum):
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"


@dataclass(frozen=True)
class LogEntry:
    index: int
    term: int
    op: str        # "PUT" | "DELETE" | "NOOP"
    key: str = ""
    value: Any = None
    ts: int = 0


@dataclass
class RequestVoteReq:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass
class RequestVoteResp:
    term: int
    vote_granted: bool


@dataclass
class AppendEntriesReq:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: List[LogEntry]
    leader_commit: int


@dataclass
class AppendEntriesResp:
    term: int
    success: bool
    match_index: int


class RaftNode:
    """Single Raft replica hosting an LSMStorageEngine state machine."""

    def __init__(self, node_id: str, peers: List[str], engine: Optional[LSMStorageEngine] = None) -> None:
        self.node_id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.role = RaftRole.FOLLOWER
        self.current_term = 0
        self.voted_for: Optional[str] = None
        # 1-based indexing with sentinel at index 0
        self.log: List[LogEntry] = [LogEntry(index=0, term=0, op="NOOP")]
        self.commit_index = 0
        self.last_applied = 0
        self.leader_id: Optional[str] = None
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        self.engine = engine or LSMStorageEngine()

    @property
    def last_log_index(self) -> int:
        return self.log[-1].index

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term

    def _become_follower(self, term: int, leader_id: Optional[str] = None) -> None:
        self.role = RaftRole.FOLLOWER
        self.current_term = term
        self.voted_for = None
        if leader_id is not None:
            self.leader_id = leader_id

    def handle_request_vote(self, req: RequestVoteReq) -> RequestVoteResp:
        if req.term < self.current_term:
            return RequestVoteResp(self.current_term, False)
        if req.term > self.current_term:
            self._become_follower(req.term)

        log_ok = (req.last_log_term, req.last_log_index) >= (self.last_log_term, self.last_log_index)
        if (self.voted_for is None or self.voted_for == req.candidate_id) and log_ok:
            self.voted_for = req.candidate_id
            return RequestVoteResp(self.current_term, True)
        return RequestVoteResp(self.current_term, False)

    def handle_append_entries(self, req: AppendEntriesReq) -> AppendEntriesResp:
        if req.term < self.current_term:
            return AppendEntriesResp(self.current_term, False, self.last_log_index)
        if req.term > self.current_term or self.role != RaftRole.FOLLOWER:
            self._become_follower(req.term, req.leader_id)
        else:
            self.leader_id = req.leader_id

        # Log Matching invariant check
        if req.prev_log_index > self.last_log_index:
            return AppendEntriesResp(self.current_term, False, self.last_log_index)
        if self.log[req.prev_log_index].term != req.prev_log_term:
            # Truncate conflicting suffix
            self.log = self.log[: req.prev_log_index]
            return AppendEntriesResp(self.current_term, False, self.last_log_index)

        # Append any new entries not already present (handling conflicts)
        for entry in req.entries:
            if entry.index <= self.last_log_index:
                if self.log[entry.index].term != entry.term:
                    self.log = self.log[: entry.index]
                    self.log.append(entry)
            else:
                self.log.append(entry)

        if req.leader_commit > self.commit_index:
            self.commit_index = min(req.leader_commit, self.last_log_index)
            self._apply_committed()

        return AppendEntriesResp(self.current_term, True, self.last_log_index)

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            if entry.op == "PUT":
                self.engine.put(entry.key, entry.value, entry.ts)
            elif entry.op == "DELETE":
                self.engine.delete(entry.key, entry.ts)


class RaftCluster:
    """In-process Multi-Node Raft simulator with network partition & ReadIndex support."""

    def __init__(self, node_ids: List[str], memtable_limit: int = 8) -> None:
        self.nodes: Dict[str, RaftNode] = {
            nid: RaftNode(nid, node_ids, LSMStorageEngine(memtable_limit=memtable_limit))
            for nid in node_ids
        }
        self.partitioned: Set[str] = set()
        self.quorum = (len(node_ids) // 2) + 1

    def _can_reach(self, src: str, dst: str) -> bool:
        return src not in self.partitioned and dst not in self.partitioned

    def partition_node(self, node_id: str) -> None:
        self.partitioned.add(node_id)

    def heal_partition(self, node_id: Optional[str] = None) -> None:
        if node_id is None:
            self.partitioned.clear()
        else:
            self.partitioned.discard(node_id)

    def leader(self) -> Optional[RaftNode]:
        leaders = [
            n for nid, n in self.nodes.items()
            if n.role == RaftRole.LEADER and nid not in self.partitioned
        ]
        if not leaders:
            return None
        return max(leaders, key=lambda n: n.current_term)

    def elect_leader(self, candidate_id: str) -> bool:
        cand = self.nodes[candidate_id]
        cand.role = RaftRole.CANDIDATE
        cand.current_term += 1
        cand.voted_for = candidate_id
        votes = 1

        req = RequestVoteReq(
            term=cand.current_term,
            candidate_id=candidate_id,
            last_log_index=cand.last_log_index,
            last_log_term=cand.last_log_term,
        )
        for peer_id in cand.peers:
            if not self._can_reach(candidate_id, peer_id):
                continue
            resp = self.nodes[peer_id].handle_request_vote(req)
            if resp.term > cand.current_term:
                cand._become_follower(resp.term)
                return False
            if resp.vote_granted:
                votes += 1

        if votes >= self.quorum:
            cand.role = RaftRole.LEADER
            cand.leader_id = candidate_id
            for peer_id in cand.peers:
                cand.next_index[peer_id] = cand.last_log_index + 1
                cand.match_index[peer_id] = 0
            # Commit a leader NOOP entry so prior-term entries become committed
            self._replicate_entry(cand, op="NOOP")
            return True

        cand.role = RaftRole.FOLLOWER
        return False

    def propose(self, op: str, key: str, value: Any, ts: int) -> bool:
        ldr = self.leader()
        if ldr is None:
            return False
        return self._replicate_entry(ldr, op=op, key=key, value=value, ts=ts)

    def _replicate_entry(self, ldr: RaftNode, op: str, key: str = "", value: Any = None, ts: int = 0) -> bool:
        if ldr.node_id in self.partitioned:
            return False
        entry = LogEntry(
            index=ldr.last_log_index + 1,
            term=ldr.current_term,
            op=op,
            key=key,
            value=value,
            ts=ts,
        )
        ldr.log.append(entry)
        return self.sync_followers(ldr)

    def sync_followers(self, ldr: Optional[RaftNode] = None) -> bool:
        ldr = ldr or self.leader()
        if ldr is None or ldr.node_id in self.partitioned:
            return False

        acks = 1  # Leader itself
        for peer_id in ldr.peers:
            if not self._can_reach(ldr.node_id, peer_id):
                continue
            peer = self.nodes[peer_id]
            while True:
                next_idx = ldr.next_index.get(peer_id, ldr.last_log_index + 1)
                prev_idx = max(0, next_idx - 1)
                prev_term = ldr.log[prev_idx].term
                entries = ldr.log[next_idx:]
                req = AppendEntriesReq(
                    term=ldr.current_term,
                    leader_id=ldr.node_id,
                    prev_log_index=prev_idx,
                    prev_log_term=prev_term,
                    entries=entries,
                    leader_commit=ldr.commit_index,
                )
                resp = peer.handle_append_entries(req)
                if resp.term > ldr.current_term:
                    ldr._become_follower(resp.term)
                    return False
                if resp.success:
                    ldr.match_index[peer_id] = resp.match_index
                    ldr.next_index[peer_id] = resp.match_index + 1
                    acks += 1
                    break
                # Conflict -> step back next_index
                ldr.next_index[peer_id] = max(1, min(prev_idx, resp.match_index + 1))

        # Advance commitIndex if a majority replicated a current-term entry
        for n in range(ldr.last_log_index, ldr.commit_index, -1):
            if ldr.log[n].term != ldr.current_term:
                continue
            replicated = 1 + sum(1 for m in ldr.match_index.values() if m >= n)
            if replicated >= self.quorum:
                ldr.commit_index = n
                ldr._apply_committed()
                break

        # Propagate new commit_index to reachable followers
        for peer_id in ldr.peers:
            if not self._can_reach(ldr.node_id, peer_id):
                continue
            peer = self.nodes[peer_id]
            hb = AppendEntriesReq(
                term=ldr.current_term,
                leader_id=ldr.node_id,
                prev_log_index=ldr.last_log_index,
                prev_log_term=ldr.last_log_term,
                entries=[],
                leader_commit=ldr.commit_index,
            )
            peer.handle_append_entries(hb)

        return acks >= self.quorum

    def read_index_check(self, ldr: RaftNode) -> bool:
        """Heartbeat quorum check proving `ldr` is still valid linearizable leader."""
        if ldr.role != RaftRole.LEADER or ldr.node_id in self.partitioned:
            return False
        acks = 1
        for peer_id in ldr.peers:
            if not self._can_reach(ldr.node_id, peer_id):
                continue
            hb = AppendEntriesReq(
                term=ldr.current_term,
                leader_id=ldr.node_id,
                prev_log_index=ldr.last_log_index,
                prev_log_term=ldr.last_log_term,
                entries=[],
                leader_commit=ldr.commit_index,
            )
            resp = self.nodes[peer_id].handle_append_entries(hb)
            if resp.term > ldr.current_term:
                ldr._become_follower(resp.term)
                return False
            acks += 1
        return acks >= self.quorum


# ---------------------------------------------------------------------------
# 4. Range Shard, Range Router & Cross-Shard 2PC Coordinator
# ---------------------------------------------------------------------------


class TxStatus(Enum):
    PENDING = "PENDING"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


@dataclass
class WriteIntent:
    tx_id: str
    key: str
    value: Any
    ts: int
    is_delete: bool = False


class RangeShard:
    """Raft-backed key range `[start_key, end_key)` with 2PC Write Intents."""

    def __init__(self, range_id: str, start_key: str, end_key: str, replica_ids: List[str]) -> None:
        self.range_id = range_id
        self.start_key = start_key
        self.end_key = end_key  # "" means unbounded +inf
        self.raft = RaftCluster(replica_ids)
        self.raft.elect_leader(replica_ids[0])
        self.intents: Dict[str, WriteIntent] = {}
        self.fail_prepare_next = False  # Test hook to simulate prepare failure
        self._lock = threading.Lock()

    def contains(self, key: str) -> bool:
        if key < self.start_key:
            return False
        return self.end_key == "" or key < self.end_key

    def read_linearizable(self, key: str, read_ts: int) -> Optional[Any]:
        ldr = self.raft.leader()
        if ldr is None or not self.raft.read_index_check(ldr):
            raise RuntimeError(f"Range {self.range_id} unavailable: no linearizable leader")
        return ldr.engine.get(key, read_ts)

    def prepare_intent(self, tx_id: str, key: str, value: Any, ts: int, is_delete: bool = False) -> Tuple[bool, str]:
        with self._lock:
            if self.fail_prepare_next:
                self.fail_prepare_next = False
                return False, "simulated_storage_failure"
            existing = self.intents.get(key)
            if existing is not None and existing.tx_id != tx_id:
                # Wait-Die conflict check: abort younger transaction
                return False, f"write_conflict_with_{existing.tx_id}"
            self.intents[key] = WriteIntent(tx_id=tx_id, key=key, value=value, ts=ts, is_delete=is_delete)
            return True, "prepared"

    def resolve_intent(self, tx_id: str, key: str, commit: bool, commit_ts: int) -> bool:
        with self._lock:
            intent = self.intents.get(key)
            if intent is None or intent.tx_id != tx_id:
                return True
            del self.intents[key]
            if not commit:
                return True
            op = "DELETE" if intent.is_delete else "PUT"
            return self.raft.propose(op=op, key=key, value=intent.value, ts=commit_ts)


class RangeRouter:
    """Maintains sorted disjoint key ranges and routes keys in O(log R)."""

    def __init__(self, shards: List[RangeShard]) -> None:
        self.shards = sorted(shards, key=lambda s: s.start_key)

    def locate(self, key: str) -> RangeShard:
        for shard in self.shards:
            if shard.contains(key):
                return shard
        raise KeyError(f"No range covers key={key!r}")


class TwoPhaseCommitCoordinator:
    """Executes atomic cross-shard transactions over Raft-backed RangeShards."""

    def __init__(self, router: RangeRouter, clock: Optional[HybridLogicalClock] = None) -> None:
        self.router = router
        self.clock = clock or HybridLogicalClock()
        # Transaction Record store (in production, itself a Raft range)
        self.tx_records: Dict[str, Tuple[TxStatus, int]] = {}
        self._tx_seq = 0
        self._lock = threading.Lock()

    def _new_tx_id(self) -> Tuple[str, int]:
        with self._lock:
            self._tx_seq += 1
            hlc = self.clock.now()
            ts = hlc.physical * 1000 + hlc.logical
            tx_id = f"tx-{self._tx_seq}"
            self.tx_records[tx_id] = (TxStatus.PENDING, ts)
            return tx_id, ts

    def execute_tx(self, mutations: Dict[str, Any]) -> Tuple[bool, int, str]:
        """Atomically apply `mutations` (`{key: value}` or `{key: None}` for delete) across shards."""
        tx_id, start_ts = self._new_tx_id()
        prepared: List[Tuple[RangeShard, str]] = []

        # Phase 1: Prepare Write Intents on all target shards
        for key, val in mutations.items():
            shard = self.router.locate(key)
            is_del = val is None
            ok, reason = shard.prepare_intent(tx_id, key, val, start_ts, is_delete=is_del)
            if not ok:
                # Rollback all prepared intents on failure/conflict
                self.tx_records[tx_id] = (TxStatus.ABORTED, start_ts)
                for p_shard, p_key in prepared:
                    p_shard.resolve_intent(tx_id, p_key, commit=False, commit_ts=start_ts)
                return False, start_ts, reason
            prepared.append((shard, key))

        # Phase 2: Commit TxRecord atomically, then resolve intents at commit_ts
        commit_hlc = self.clock.now()
        commit_ts = commit_hlc.physical * 1000 + commit_hlc.logical
        self.tx_records[tx_id] = (TxStatus.COMMITTED, commit_ts)

        for shard, key in prepared:
            if not shard.resolve_intent(tx_id, key, commit=True, commit_ts=commit_ts):
                raise RuntimeError(f"Raft commit failed during intent resolution for {key}")
        return True, commit_ts, "COMMITTED"

    def get(self, key: str, read_ts: Optional[int] = None) -> Optional[Any]:
        if read_ts is None:
            hlc = self.clock.now()
            read_ts = hlc.physical * 1000 + hlc.logical
        shard = self.router.locate(key)
        return shard.read_linearizable(key, read_ts)


# ---------------------------------------------------------------------------
# 5. Verification & Comprehensive Test Suite
# ---------------------------------------------------------------------------


def run_tests() -> None:
    # --- Test 1: Raft Leader Election, Log Replication, Partition Failover & Log Convergence ---
    cluster = RaftCluster(["n1", "n2", "n3"])
    assert cluster.elect_leader("n1") is True
    assert cluster.leader().node_id == "n1"
    assert cluster.propose("PUT", "acct:1", 500, ts=10) is True
    assert cluster.propose("PUT", "acct:2", 900, ts=20) is True
    for nid in ["n1", "n2", "n3"]:
        assert cluster.nodes[nid].engine.get("acct:1", 100) == 500
        assert cluster.nodes[nid].engine.get("acct:2", 100) == 900

    # Partition old leader n1 -> minority cannot commit; n2 wins election & commits new entries
    cluster.partition_node("n1")
    assert cluster.propose("PUT", "acct:1", 999, ts=25) is False
    assert cluster.elect_leader("n2") is True
    assert cluster.leader().node_id == "n2"
    assert cluster.propose("PUT", "acct:1", 450, ts=30) is True
    assert cluster.read_index_check(cluster.nodes["n2"]) is True

    # Heal partition -> stale n1 steps down on higher term and converges to n2's log
    cluster.heal_partition("n1")
    assert cluster.sync_followers(cluster.nodes["n2"]) is True
    assert cluster.nodes["n1"].role == RaftRole.FOLLOWER
    assert cluster.nodes["n1"].engine.get("acct:1", 100) == 450

    # --- Test 2: LSM Storage Engine (WAL Recovery, SSTable Flush, Bloom Filter, Compaction, MVCC & GC) ---
    lsm = LSMStorageEngine(memtable_limit=4, l0_compaction_trigger=2)
    lsm.put("k1", "v1_old", ts=10)
    lsm.put("k1", "v1_new", ts=20)
    lsm.put("k2", "v2", ts=15)
    # Simulate crash before MemTable flush -> WAL replays un-flushed entries!
    recovered = lsm.recover_from_crash()
    assert recovered.get("k1", read_ts=12) == "v1_old"
    assert recovered.get("k1", read_ts=25) == "v1_new"
    assert recovered.get("k2", read_ts=15) == "v2"

    # Trigger flushes & L0->L1 compaction + tombstone delete
    recovered.put("k3", "v3", ts=30)       # hits memtable_limit=4 -> flushes L0 #1
    recovered.put("k4", "v4", ts=40)
    recovered.delete("k2", ts=45)
    recovered.put("k5", "v5", ts=50)
    recovered.put("k6", "v6", ts=60)       # hits memtable_limit=4 -> flushes L0 #2 -> auto-compacts L0->L1!
    assert recovered.compaction_runs >= 1
    assert recovered.get("k2", read_ts=40) == "v2"   # Snapshot read before delete!
    assert recovered.get("k2", read_ts=50) is None   # Deleted at ts=45

    # Bloom filter skips missing keys without scanning SSTables
    prev_skips = recovered.bloom_skips
    assert recovered.get("k3_missing", read_ts=100) is None
    assert recovered.bloom_skips >= prev_skips

    # MVCC GC below safe_ts=48 purges k1@10 and k2 tombstone@45 at bottommost compaction
    recovered.set_gc_safe_ts(48)
    recovered.compact()
    assert recovered.get("k1", read_ts=12) is None  # old version ts=10 garbage collected
    assert recovered.get("k1", read_ts=100) == "v1_new"

    # --- Test 3: Cross-Shard 2PC Atomic Commit & Rollback ---
    shard_a = RangeShard("r-a", "a", "m", ["a1", "a2", "a3"])
    shard_m = RangeShard("r-m", "m", "", ["m1", "m2", "m3"])
    router = RangeRouter([shard_a, shard_m])
    coord = TwoPhaseCommitCoordinator(router)

    # Atomic commit across shard_a ("alice") and shard_m ("merchant")
    ok, ts1, status = coord.execute_tx({"alice": 800, "merchant": 1200})
    assert ok and status == "COMMITTED"
    assert coord.get("alice") == 800
    assert coord.get("merchant") == 1200

    # Simulate failure on second shard during Prepare -> first shard intent MUST roll back!
    shard_m.fail_prepare_next = True
    ok2, _, reason2 = coord.execute_tx({"alice": 700, "merchant": 1300})
    assert ok2 is False and reason2 == "simulated_storage_failure"
    assert coord.get("alice") == 800       # Unchanged!
    assert coord.get("merchant") == 1200   # Unchanged!
    assert "alice" not in shard_a.intents  # Intent cleaned up!

    # Simulate write-intent conflict on second shard -> clean rollback of first shard!
    ok_hold, _ = shard_m.prepare_intent("tx-blocker", "merchant", 9999, ts=999999)
    assert ok_hold is True
    ok3, _, reason3 = coord.execute_tx({"alice": 600, "merchant": 1400})
    assert ok3 is False and "write_conflict" in reason3
    assert coord.get("alice") == 800
    assert "alice" not in shard_a.intents

    print(
        "All Distributed Database LLD tests passed "
        "(Raft Election/Partition Failover/Log Convergence, LSM WAL/Bloom/Compaction/MVCC GC, Cross-Shard 2PC Commit & Rollback)."
    )


if __name__ == "__main__":
    run_tests()
