"""Low-Level Design (LLD) reference implementation for a Distributed File System
(GFS / HDFS / Colossus style) covering Metadata, Replication, and Chunk Storage.

Demonstrates:
- `ClockSource` abstraction (`SystemMonotonicClock`, `SimulatedMonotonicClock`) for
  deterministic lease expiration and heartbeat timeout testing.
- **Metadata Tier (`MetadataService`, `MetadataWAL`, `Inode`, `ChunkMeta`)**:
  - Hierarchical namespace (`mkdir`, `create_file`, `list_dir`, `rename`, `delete_file`)
  - Append-only Write-Ahead Log (`MetadataWAL`) + periodic Checkpoint snapshots for crash recovery
  - Soft-state chunk location reconstruction purely from ChunkServer block reports
  - Rack-aware replica placement (no two replicas on same node; spreads across racks)
  - Primary ChunkServer leases (`lease_expires_at_ms`) and monotonic `ChunkVersion` fencing
  - Lazy delete tombstones + orphan chunk garbage collection
  - Prioritized self-healing (chunks with fewest surviving replicas healed first)
- **Storage & Replication Tier (`ChunkServer`, `ChunkBlockStore`)**:
  - Fixed-size chunking (`chunk_size_bytes`) with sub-block `CRC32` checksums (`block_size_bytes`)
  - Silent bit-rot detection on read & background scrubber
  - Two-phase pipelined write:
    1) `push_data()` daisy-chain streaming (`Client -> Primary -> Secondary -> Tertiary`)
    2) `commit_write()` serialized by Primary and replicated in identical order
  - `ChunkVersion` validation rejecting stale writes or reads from lagging replicas
- **Client SDK (`DFSClient`)**:
  - Metadata location caching with invalidation on error
  - Multi-chunk streaming writes, atomic `append_file`, and cross-chunk reads
  - Transparent read failover when a replica is offline or fails CRC32 checksum verification
"""

from __future__ import annotations

import copy
import threading
import time
import uuid
import zlib
from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Exceptions & Monotonic Clock Abstraction
# ---------------------------------------------------------------------------

class DFSError(Exception):
    """Base exception for Distributed File System errors."""


class PathNotFoundError(DFSError):
    """Raised when a file or directory path does not exist."""


class PathAlreadyExistsError(DFSError):
    """Raised when creating a file or directory that already exists."""


class InvalidOperationError(DFSError):
    """Raised on invalid namespace operations (e.g., reading a directory)."""


class NoHealthyReplicasError(DFSError):
    """Raised when all chunk replicas are unavailable or corrupted."""


class StaleChunkVersionError(DFSError):
    """Raised when an operation targets an outdated chunk version."""


class LeaseExpiredError(DFSError):
    """Raised when a Primary ChunkServer's write lease is missing or expired."""


class ChunkCorruptedError(DFSError):
    """Raised when a ChunkServer detects a CRC32 checksum mismatch."""


class InsufficientNodesError(DFSError):
    """Raised when the cluster lacks enough live nodes for target replication."""


class ClockSource(ABC):
    """Monotonic clock interface immune to NTP wall-clock jumps."""

    @abstractmethod
    def now_ms(self) -> int:
        """Return monotonic timestamp in milliseconds."""


class SystemMonotonicClock(ClockSource):
    """Production clock using OS monotonic timer."""

    def now_ms(self) -> int:
        return time.monotonic_ns() // 1_000_000


class SimulatedMonotonicClock(ClockSource):
    """Thread-safe deterministic clock for testing timeouts without sleeps."""

    def __init__(self, initial_ms: int = 100_000) -> None:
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
# 2. Domain Models & Metadata WAL
# ---------------------------------------------------------------------------

class InodeType(Enum):
    FILE = "FILE"
    DIR = "DIR"


@dataclass
class Inode:
    inode_id: int
    path: str
    inode_type: InodeType
    replication_factor: int = 3
    chunk_size_bytes: int = 64 * 1024 * 1024
    size_bytes: int = 0
    chunk_ids: List[int] = field(default_factory=list)
    children: Set[str] = field(default_factory=set)
    deleted: bool = False
    deleted_at_ms: Optional[int] = None


@dataclass
class ChunkMeta:
    chunk_id: int
    inode_id: int
    chunk_index: int
    version: int = 1
    size_bytes: int = 0
    # Soft state rebuilt from ChunkServer heartbeats/block reports (not persisted in WAL)
    replica_node_ids: Set[str] = field(default_factory=set)
    primary_node_id: Optional[str] = None
    lease_expires_at_ms: int = 0


@dataclass(frozen=True)
class ChunkWritePlan:
    chunk_id: int
    version: int
    primary_node_id: str
    replica_chain: Tuple[str, ...]
    lease_expires_at_ms: int
    chunk_size_bytes: int


@dataclass(frozen=True)
class ChunkReadPlan:
    chunk_id: int
    version: int
    replica_node_ids: Tuple[str, ...]
    chunk_size_bytes: int


@dataclass
class NodeInfo:
    node_id: str
    rack_id: str
    last_heartbeat_ms: int
    alive: bool = True
    used_bytes: int = 0
    reported_chunks: Dict[int, int] = field(default_factory=dict)  # chunk_id -> version


@dataclass(frozen=True)
class HeartbeatResponse:
    stale_chunk_ids: Tuple[int, ...]
    delete_chunk_ids: Tuple[int, ...]
    replication_tasks: Tuple[Tuple[int, int, str], ...]  # (chunk_id, version, source_node_id)


@dataclass(frozen=True)
class WALRecord:
    seq_id: int
    op_type: str
    payload: Dict


@dataclass
class MetadataSnapshot:
    wal_seq_id: int
    next_inode_id: int
    next_chunk_id: int
    inodes: Dict[str, Inode]
    chunks: Dict[int, ChunkMeta]


class MetadataWAL:
    """Thread-safe Write-Ahead Log + Checkpoint store for durable Metadata state."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._seq_id = 0
        self._records: List[WALRecord] = []
        self._snapshot: Optional[MetadataSnapshot] = None

    def append(self, op_type: str, payload: Dict) -> int:
        with self._lock:
            self._seq_id += 1
            record = WALRecord(
                seq_id=self._seq_id,
                op_type=op_type,
                payload=copy.deepcopy(payload),
            )
            self._records.append(record)
            return self._seq_id

    def save_checkpoint(self, snapshot: MetadataSnapshot) -> None:
        with self._lock:
            # Strip transient replica locations before persisting snapshot
            clean_chunks: Dict[int, ChunkMeta] = {}
            for cid, cmeta in snapshot.chunks.items():
                clean_chunks[cid] = ChunkMeta(
                    chunk_id=cmeta.chunk_id,
                    inode_id=cmeta.inode_id,
                    chunk_index=cmeta.chunk_index,
                    version=cmeta.version,
                    size_bytes=cmeta.size_bytes,
                )
            self._snapshot = MetadataSnapshot(
                wal_seq_id=snapshot.wal_seq_id,
                next_inode_id=snapshot.next_inode_id,
                next_chunk_id=snapshot.next_chunk_id,
                inodes=copy.deepcopy(snapshot.inodes),
                chunks=clean_chunks,
            )
            self._records = [r for r in self._records if r.seq_id > snapshot.wal_seq_id]

    def load_recovery_state(self) -> Tuple[Optional[MetadataSnapshot], List[WALRecord]]:
        with self._lock:
            snap = copy.deepcopy(self._snapshot) if self._snapshot else None
            tail = copy.deepcopy(self._records)
            return snap, tail

    @property
    def current_seq_id(self) -> int:
        with self._lock:
            return self._seq_id


# ---------------------------------------------------------------------------
# 3. Storage Layer: ChunkBlockStore & ChunkServer
# ---------------------------------------------------------------------------

@dataclass
class LocalChunkData:
    chunk_id: int
    version: int
    data: bytearray
    block_checksums: List[int]
    write_lock: threading.Lock = field(default_factory=threading.Lock)


class ChunkBlockStore:
    """Stores chunks on local node storage with per-block CRC32 integrity checks."""

    def __init__(self, block_size_bytes: int = 64) -> None:
        if block_size_bytes <= 0:
            raise ValueError("block_size_bytes must be positive")
        self._block_size = block_size_bytes
        self._lock = threading.RLock()
        self._chunks: Dict[int, LocalChunkData] = {}
        self._staged_buffers: Dict[str, bytes] = {}

    def _compute_block_checksums(self, buf: bytearray) -> List[int]:
        checksums: List[int] = []
        for start in range(0, len(buf), self._block_size):
            end = min(start + self._block_size, len(buf))
            checksums.append(zlib.crc32(buf[start:end]) & 0xFFFFFFFF)
        return checksums

    def stage_data(self, write_id: str, data: bytes) -> None:
        with self._lock:
            self._staged_buffers[write_id] = data

    def discard_staged(self, write_id: str) -> None:
        with self._lock:
            self._staged_buffers.pop(write_id, None)

    def ensure_chunk(self, chunk_id: int, version: int) -> None:
        with self._lock:
            existing = self._chunks.get(chunk_id)
            if existing is None:
                self._chunks[chunk_id] = LocalChunkData(
                    chunk_id=chunk_id,
                    version=version,
                    data=bytearray(),
                    block_checksums=[],
                )
            elif version > existing.version:
                existing.version = version

    def commit_staged(
        self, chunk_id: int, expected_version: int, write_id: str, offset: Optional[int]
    ) -> Tuple[int, int]:
        """Apply staged bytes at `offset` (or append if `offset is None`).

        Returns `(committed_offset, new_chunk_size)`.
        """
        with self._lock:
            payload = self._staged_buffers.pop(write_id, None)
            if payload is None:
                raise DFSError(f"Missing staged payload for write_id={write_id}")
            chunk = self._chunks.get(chunk_id)
            if chunk is None:
                chunk = LocalChunkData(
                    chunk_id=chunk_id,
                    version=expected_version,
                    data=bytearray(),
                    block_checksums=[],
                )
                self._chunks[chunk_id] = chunk
            elif chunk.version > expected_version:
                raise StaleChunkVersionError(
                    f"Chunk {chunk_id} local v{chunk.version} > expected v{expected_version}"
                )
            elif expected_version > chunk.version:
                chunk.version = expected_version

        with chunk.write_lock:
            write_offset = len(chunk.data) if offset is None else offset
            required_len = write_offset + len(payload)
            if required_len > len(chunk.data):
                chunk.data.extend(b"\x00" * (required_len - len(chunk.data)))
            chunk.data[write_offset:required_len] = payload
            # Recompute affected block checksums
            start_blk = write_offset // self._block_size
            end_blk = (max(write_offset, required_len - 1) // self._block_size) if required_len > 0 else -1
            needed_blocks = (len(chunk.data) + self._block_size - 1) // self._block_size
            while len(chunk.block_checksums) < needed_blocks:
                chunk.block_checksums.append(0)
            for blk_idx in range(start_blk, end_blk + 1):
                b_start = blk_idx * self._block_size
                b_end = min(b_start + self._block_size, len(chunk.data))
                chunk.block_checksums[blk_idx] = zlib.crc32(chunk.data[b_start:b_end]) & 0xFFFFFFFF
            return write_offset, len(chunk.data)

    def read(self, chunk_id: int, min_version: int, offset: int, length: int) -> bytes:
        with self._lock:
            chunk = self._chunks.get(chunk_id)
            if chunk is None:
                raise DFSError(f"Chunk {chunk_id} not found on store")

        with chunk.write_lock:
            if chunk.version < min_version:
                raise StaleChunkVersionError(
                    f"Chunk {chunk_id} stale: local v{chunk.version} < expected v{min_version}"
                )
            if offset < 0 or offset > len(chunk.data):
                return b""
            end = min(offset + length, len(chunk.data))
            if end <= offset:
                return b""

            # Verify CRC32 for every 64KB-style block touched by [offset, end)
            first_blk = offset // self._block_size
            last_blk = (end - 1) // self._block_size
            for blk_idx in range(first_blk, last_blk + 1):
                b_start = blk_idx * self._block_size
                b_end = min(b_start + self._block_size, len(chunk.data))
                actual_crc = zlib.crc32(chunk.data[b_start:b_end]) & 0xFFFFFFFF
                expected_crc = chunk.block_checksums[blk_idx]
                if actual_crc != expected_crc:
                    raise ChunkCorruptedError(
                        f"Bit-rot detected on chunk {chunk_id} block {blk_idx}: "
                        f"expected={expected_crc:#x}, actual={actual_crc:#x}"
                    )
            return bytes(chunk.data[offset:end])

    def install_replica(self, chunk_id: int, version: int, raw_bytes: bytes) -> None:
        buf = bytearray(raw_bytes)
        checksums = self._compute_block_checksums(buf)
        with self._lock:
            self._chunks[chunk_id] = LocalChunkData(
                chunk_id=chunk_id,
                version=version,
                data=buf,
                block_checksums=checksums,
            )

    def delete_chunk(self, chunk_id: int) -> None:
        with self._lock:
            self._chunks.pop(chunk_id, None)

    def get_chunk_size(self, chunk_id: int) -> int:
        with self._lock:
            chunk = self._chunks.get(chunk_id)
            return len(chunk.data) if chunk else 0

    def list_chunk_versions(self) -> Dict[int, int]:
        with self._lock:
            return {cid: c.version for cid, c in self._chunks.items()}

    def total_used_bytes(self) -> int:
        with self._lock:
            return sum(len(c.data) for c in self._chunks.values())

    def scrub_all(self) -> List[int]:
        """Background integrity scrubber returning corrupted chunk IDs."""
        corrupted: List[int] = []
        with self._lock:
            chunk_ids = list(self._chunks.keys())
        for cid in chunk_ids:
            with self._lock:
                chunk = self._chunks.get(cid)
            if chunk is None:
                continue
            with chunk.write_lock:
                for blk_idx, expected_crc in enumerate(chunk.block_checksums):
                    b_start = blk_idx * self._block_size
                    b_end = min(b_start + self._block_size, len(chunk.data))
                    actual_crc = zlib.crc32(chunk.data[b_start:b_end]) & 0xFFFFFFFF
                    if actual_crc != expected_crc:
                        corrupted.append(cid)
                        break
        return corrupted

    def corrupt_byte_for_test(self, chunk_id: int, offset: int) -> None:
        """Simulates silent disk bit-rot without updating block CRC32."""
        with self._lock:
            chunk = self._chunks[chunk_id]
        with chunk.write_lock:
            chunk.data[offset] ^= 0xFF


class ChunkServer:
    """Data-plane storage node handling pipelined writes, Primary serialization, and reads."""

    def __init__(
        self,
        node_id: str,
        rack_id: str,
        clock: ClockSource,
        block_size_bytes: int = 64,
    ) -> None:
        self.node_id = node_id
        self.rack_id = rack_id
        self._clock = clock
        self._store = ChunkBlockStore(block_size_bytes=block_size_bytes)
        self._online = True
        self._lease_lock = threading.Lock()
        # Primary leases granted by Metadata: chunk_id -> (version, expires_at_ms)
        self._primary_leases: Dict[int, Tuple[int, int]] = {}
        # Serializes mutations per chunk on the Primary
        self._chunk_commit_locks: Dict[int, threading.Lock] = defaultdict(threading.Lock)
        # Tracks corrupted chunks discovered locally so block reports omit them
        self._corrupted_chunks: Set[int] = set()

    @property
    def is_online(self) -> bool:
        return self._online

    def set_online(self, online: bool) -> None:
        self._online = online

    def _require_online(self) -> None:
        if not self._online:
            raise ConnectionError(f"ChunkServer {self.node_id} is offline")

    def grant_primary_lease(self, chunk_id: int, version: int, expires_at_ms: int) -> None:
        self._require_online()
        self._store.ensure_chunk(chunk_id, version)
        with self._lease_lock:
            self._primary_leases[chunk_id] = (version, expires_at_ms)

    def push_data(
        self,
        write_id: str,
        data: bytes,
        forward_targets: List["ChunkServer"],
    ) -> None:
        """Phase 1 of GFS write: pipeline bytes down the daisy chain."""
        self._require_online()
        self._store.stage_data(write_id, data)
        if forward_targets:
            next_node = forward_targets[0]
            next_node.push_data(write_id, data, forward_targets[1:])

    def apply_secondary_write(
        self, chunk_id: int, version: int, write_id: str, offset: Optional[int]
    ) -> Tuple[int, int]:
        self._require_online()
        return self._store.commit_staged(chunk_id, version, write_id, offset)

    def commit_write_as_primary(
        self,
        chunk_id: int,
        version: int,
        write_id: str,
        offset: Optional[int],
        secondaries: List["ChunkServer"],
        max_chunk_size: int,
    ) -> Tuple[int, int, bool]:
        """Phase 2 of GFS write: Primary assigns serial order & commits across replicas.

        Returns `(committed_offset, new_chunk_size, needs_next_chunk_retry)` where
        `needs_next_chunk_retry=True` occurs for atomic appends exceeding `max_chunk_size`.
        """
        self._require_online()
        with self._lease_lock:
            lease = self._primary_leases.get(chunk_id)
            if lease is None or lease[0] != version or self._clock.now_ms() > lease[1]:
                raise LeaseExpiredError(
                    f"Node {self.node_id} lacks valid lease for chunk {chunk_id} v{version}"
                )

        commit_lock = self._chunk_commit_locks[chunk_id]
        with commit_lock:
            staged_len = len(self._store._staged_buffers.get(write_id, b""))
            # Atomic append boundary check: pad remaining space if payload doesn't fit
            if offset is None:
                cur_size = self._store.get_chunk_size(chunk_id)
                if cur_size + staged_len > max_chunk_size and cur_size > 0:
                    pad_len = max_chunk_size - cur_size
                    if pad_len > 0:
                        pad_id = f"pad-{write_id}"
                        pad_bytes = b"\x00" * pad_len
                        self._store.stage_data(pad_id, pad_bytes)
                        self._store.commit_staged(chunk_id, version, pad_id, cur_size)
                        for sec in secondaries:
                            sec._store.stage_data(pad_id, pad_bytes)
                            sec.apply_secondary_write(chunk_id, version, pad_id, cur_size)
                    return cur_size, max_chunk_size, True

            committed_offset, new_size = self._store.commit_staged(
                chunk_id, version, write_id, offset
            )
            for sec in secondaries:
                sec.apply_secondary_write(chunk_id, version, write_id, committed_offset)
            return committed_offset, new_size, False

    def read_chunk(self, chunk_id: int, min_version: int, offset: int, length: int) -> bytes:
        self._require_online()
        if chunk_id in self._corrupted_chunks:
            raise ChunkCorruptedError(f"Chunk {chunk_id} previously marked corrupted on {self.node_id}")
        try:
            return self._store.read(chunk_id, min_version, offset, length)
        except ChunkCorruptedError:
            self._corrupted_chunks.add(chunk_id)
            raise

    def replicate_from(self, chunk_id: int, version: int, source: "ChunkServer") -> int:
        """Pulls verified chunk payload from a healthy source replica."""
        self._require_online()
        src_size = source._store.get_chunk_size(chunk_id)
        data = source.read_chunk(chunk_id, version, 0, src_size)
        self._store.install_replica(chunk_id, version, data)
        self._corrupted_chunks.discard(chunk_id)
        return len(data)

    def send_heartbeat(self, metadata: "MetadataService") -> HeartbeatResponse:
        self._require_online()
        # Exclude corrupted chunks so Metadata treats them as missing and heals them
        versions = {
            cid: ver
            for cid, ver in self._store.list_chunk_versions().items()
            if cid not in self._corrupted_chunks
        }
        resp = metadata.heartbeat(
            node_id=self.node_id,
            rack_id=self.rack_id,
            used_bytes=self._store.total_used_bytes(),
            reported_chunks=versions,
        )
        for cid in resp.stale_chunk_ids:
            self._store.delete_chunk(cid)
        for cid in resp.delete_chunk_ids:
            self._store.delete_chunk(cid)
        return resp

    def run_scrubber(self) -> List[int]:
        self._require_online()
        bad = self._store.scrub_all()
        self._corrupted_chunks.update(bad)
        return bad

    def corrupt_byte_for_test(self, chunk_id: int, offset: int) -> None:
        self._store.corrupt_byte_for_test(chunk_id, offset)

    def get_local_chunk_version(self, chunk_id: int) -> Optional[int]:
        return self._store.list_chunk_versions().get(chunk_id)


# ---------------------------------------------------------------------------
# 4. Control Plane: MetadataService
# ---------------------------------------------------------------------------

class MetadataService:
    """Central Metadata Coordinator with WAL, Checkpoints, Leases, and Healing."""

    def __init__(
        self,
        clock: ClockSource,
        wal: Optional[MetadataWAL] = None,
        default_chunk_size: int = 1024,
        default_rf: int = 3,
        lease_duration_ms: int = 60_000,
        heartbeat_timeout_ms: int = 30_000,
        trash_retention_ms: int = 60_000,
    ) -> None:
        self._clock = clock
        self._wal = wal or MetadataWAL()
        self._default_chunk_size = default_chunk_size
        self._default_rf = default_rf
        self._lease_duration_ms = lease_duration_ms
        self._heartbeat_timeout_ms = heartbeat_timeout_ms
        self._trash_retention_ms = trash_retention_ms

        self._lock = threading.RLock()
        self._next_inode_id = 1
        self._next_chunk_id = 1000
        self._inodes: Dict[str, Inode] = {
            "/": Inode(inode_id=1, path="/", inode_type=InodeType.DIR)
        }
        self._chunks: Dict[int, ChunkMeta] = {}
        self._trash: Dict[str, Inode] = {}  # original_path -> deleted Inode
        self._nodes: Dict[str, NodeInfo] = {}
        self._pending_replications: Dict[str, List[Tuple[int, int, str]]] = defaultdict(list)
        self._pending_deletions: Dict[str, Set[int]] = defaultdict(set)

    # ---- Path Helpers ----

    @staticmethod
    def _normalize_path(path: str) -> str:
        if not path.startswith("/"):
            raise ValueError(f"Path must be absolute: {path}")
        if path != "/" and path.endswith("/"):
            path = path.rstrip("/")
        return path

    @staticmethod
    def _split_parent(path: str) -> Tuple[str, str]:
        idx = path.rfind("/")
        parent = "/" if idx == 0 else path[:idx]
        name = path[idx + 1 :]
        return parent, name

    # ---- Namespace Operations (WAL-Logged) ----

    def mkdir(self, path: str) -> Inode:
        path = self._normalize_path(path)
        with self._lock:
            if path in self._inodes:
                raise PathAlreadyExistsError(path)
            parent_path, child_name = self._split_parent(path)
            parent = self._inodes.get(parent_path)
            if parent is None or parent.inode_type != InodeType.DIR:
                raise PathNotFoundError(f"Parent directory not found: {parent_path}")

            self._next_inode_id += 1
            inode_id = self._next_inode_id
            self._wal.append(
                "MKDIR",
                {"inode_id": inode_id, "path": path, "parent": parent_path, "name": child_name},
            )
            node = Inode(inode_id=inode_id, path=path, inode_type=InodeType.DIR)
            self._inodes[path] = node
            parent.children.add(child_name)
            return copy.deepcopy(node)

    def create_file(
        self,
        path: str,
        replication_factor: Optional[int] = None,
        chunk_size_bytes: Optional[int] = None,
    ) -> Inode:
        path = self._normalize_path(path)
        rf = replication_factor or self._default_rf
        chunk_size = chunk_size_bytes or self._default_chunk_size
        with self._lock:
            if path in self._inodes:
                raise PathAlreadyExistsError(path)
            parent_path, child_name = self._split_parent(path)
            parent = self._inodes.get(parent_path)
            if parent is None or parent.inode_type != InodeType.DIR:
                raise PathNotFoundError(f"Parent directory not found: {parent_path}")

            self._next_inode_id += 1
            inode_id = self._next_inode_id
            self._wal.append(
                "CREATE_FILE",
                {
                    "inode_id": inode_id,
                    "path": path,
                    "parent": parent_path,
                    "name": child_name,
                    "rf": rf,
                    "chunk_size": chunk_size,
                },
            )
            node = Inode(
                inode_id=inode_id,
                path=path,
                inode_type=InodeType.FILE,
                replication_factor=rf,
                chunk_size_bytes=chunk_size,
            )
            self._inodes[path] = node
            parent.children.add(child_name)
            return copy.deepcopy(node)

    def list_dir(self, path: str) -> List[str]:
        path = self._normalize_path(path)
        with self._lock:
            node = self._inodes.get(path)
            if node is None:
                raise PathNotFoundError(path)
            if node.inode_type != InodeType.DIR:
                raise InvalidOperationError(f"Not a directory: {path}")
            return sorted(node.children)

    def stat(self, path: str) -> Inode:
        path = self._normalize_path(path)
        with self._lock:
            node = self._inodes.get(path)
            if node is None:
                raise PathNotFoundError(path)
            return copy.deepcopy(node)

    def rename(self, src_path: str, dst_path: str) -> None:
        src_path = self._normalize_path(src_path)
        dst_path = self._normalize_path(dst_path)
        if src_path == "/":
            raise InvalidOperationError("Cannot rename root directory")
        with self._lock:
            src_node = self._inodes.get(src_path)
            if src_node is None:
                raise PathNotFoundError(src_path)
            if dst_path in self._inodes:
                raise PathAlreadyExistsError(dst_path)
            dst_parent_path, dst_name = self._split_parent(dst_path)
            dst_parent = self._inodes.get(dst_parent_path)
            if dst_parent is None or dst_parent.inode_type != InodeType.DIR:
                raise PathNotFoundError(dst_parent_path)

            src_parent_path, src_name = self._split_parent(src_path)
            self._wal.append("RENAME", {"src": src_path, "dst": dst_path})
            self._apply_rename(src_path, dst_path, src_parent_path, src_name, dst_parent_path, dst_name)

    def _apply_rename(
        self,
        src_path: str,
        dst_path: str,
        src_parent_path: str,
        src_name: str,
        dst_parent_path: str,
        dst_name: str,
    ) -> None:
        self._inodes[src_parent_path].children.discard(src_name)
        self._inodes[dst_parent_path].children.add(dst_name)
        prefix = src_path + "/"
        moving = [p for p in self._inodes if p == src_path or p.startswith(prefix)]
        for old_p in moving:
            inode = self._inodes.pop(old_p)
            new_p = dst_path + old_p[len(src_path) :]
            inode.path = new_p
            self._inodes[new_p] = inode

    def delete_file(self, path: str) -> None:
        """Lazy delete: marks inode as tombstone; blocks are GC'd asynchronously."""
        path = self._normalize_path(path)
        now = self._clock.now_ms()
        with self._lock:
            node = self._inodes.get(path)
            if node is None:
                raise PathNotFoundError(path)
            if node.inode_type != InodeType.FILE:
                raise InvalidOperationError("delete_file only supports files")
            parent_path, child_name = self._split_parent(path)
            self._wal.append("DELETE_FILE", {"path": path, "deleted_at_ms": now})
            self._inodes[parent_path].children.discard(child_name)
            node = self._inodes.pop(path)
            node.deleted = True
            node.deleted_at_ms = now
            self._trash[f"{path}#{node.inode_id}"] = node

    # ---- Rack-Aware Replica Placement ----

    def _select_rack_aware_nodes(
        self, rf: int, exclude_nodes: Optional[Set[str]] = None
    ) -> List[NodeInfo]:
        exclude = exclude_nodes or set()
        now = self._clock.now_ms()
        candidates = [
            n
            for n in self._nodes.values()
            if n.alive and (now - n.last_heartbeat_ms) <= self._heartbeat_timeout_ms and n.node_id not in exclude
        ]
        if len(candidates) < rf:
            raise InsufficientNodesError(
                f"Need {rf} live nodes, only {len(candidates)} available"
            )
        # Sort by disk usage so newly added or emptier nodes are balanced
        candidates.sort(key=lambda n: (n.used_bytes, n.node_id))

        selected: List[NodeInfo] = []
        used_racks: Set[str] = set()
        # Pass 1: pick nodes on distinct racks first
        for n in candidates:
            if len(selected) == rf:
                break
            if n.rack_id not in used_racks:
                selected.append(n)
                used_racks.add(n.rack_id)
        # Pass 2: fill any remaining replicas from least-loaded nodes on existing racks
        if len(selected) < rf:
            chosen_ids = {n.node_id for n in selected}
            for n in candidates:
                if len(selected) == rf:
                    break
                if n.node_id not in chosen_ids:
                    selected.append(n)
                    chosen_ids.add(n.node_id)
        return selected

    # ---- Chunk Allocation, Leases & Lookups ----

    def get_write_plan(
        self, path: str, chunk_index: int, cluster_nodes: Dict[str, ChunkServer]
    ) -> ChunkWritePlan:
        """Allocates chunk if needed, bumps ChunkVersion, and grants/renews Primary lease."""
        path = self._normalize_path(path)
        now = self._clock.now_ms()
        with self._lock:
            inode = self._inodes.get(path)
            if inode is None or inode.inode_type != InodeType.FILE:
                raise PathNotFoundError(path)
            if chunk_index > len(inode.chunk_ids):
                raise InvalidOperationError(
                    f"Cannot allocate sparse chunk {chunk_index}; current len={len(inode.chunk_ids)}"
                )

            if chunk_index == len(inode.chunk_ids):
                # Allocate brand-new chunk with rack-aware replicas
                chosen = self._select_rack_aware_nodes(inode.replication_factor)
                self._next_chunk_id += 1
                cid = self._next_chunk_id
                self._wal.append(
                    "ALLOC_CHUNK",
                    {"path": path, "chunk_id": cid, "chunk_index": chunk_index},
                )
                inode.chunk_ids.append(cid)
                cmeta = ChunkMeta(
                    chunk_id=cid,
                    inode_id=inode.inode_id,
                    chunk_index=chunk_index,
                    version=1,
                    replica_node_ids={n.node_id for n in chosen},
                )
                self._chunks[cid] = cmeta
                replica_ids = [n.node_id for n in chosen]
            else:
                cid = inode.chunk_ids[chunk_index]
                cmeta = self._chunks[cid]
                live_replicas = [
                    nid
                    for nid in sorted(cmeta.replica_node_ids)
                    if nid in self._nodes
                    and self._nodes[nid].alive
                    and (now - self._nodes[nid].last_heartbeat_ms) <= self._heartbeat_timeout_ms
                ]
                if not live_replicas:
                    raise NoHealthyReplicasError(f"Chunk {cid} has no live replicas")
                replica_ids = live_replicas

            # Grant or renew Primary Lease; bump version on new lease grant (GFS fencing!)
            need_new_lease = (
                cmeta.primary_node_id not in replica_ids
                or now >= cmeta.lease_expires_at_ms
            )
            if need_new_lease:
                cmeta.version += 1
                cmeta.primary_node_id = replica_ids[0]
                self._wal.append(
                    "BUMP_CHUNK_VERSION",
                    {"chunk_id": cid, "version": cmeta.version},
                )
            cmeta.lease_expires_at_ms = now + self._lease_duration_ms
            primary_id = cmeta.primary_node_id
            ordered_chain = [primary_id] + [nid for nid in replica_ids if nid != primary_id]

            # Push lease & bumped version to live replicas
            for nid in ordered_chain:
                srv = cluster_nodes[nid]
                if nid == primary_id:
                    srv.grant_primary_lease(cid, cmeta.version, cmeta.lease_expires_at_ms)
                else:
                    srv._store.ensure_chunk(cid, cmeta.version)

            return ChunkWritePlan(
                chunk_id=cid,
                version=cmeta.version,
                primary_node_id=primary_id,
                replica_chain=tuple(ordered_chain),
                lease_expires_at_ms=cmeta.lease_expires_at_ms,
                chunk_size_bytes=inode.chunk_size_bytes,
            )

    def update_file_size(self, path: str, chunk_id: int, chunk_size: int, total_file_size: int) -> None:
        path = self._normalize_path(path)
        with self._lock:
            inode = self._inodes.get(path)
            if inode is None:
                return
            cmeta = self._chunks.get(chunk_id)
            if cmeta is not None:
                cmeta.size_bytes = max(cmeta.size_bytes, chunk_size)
            new_size = max(inode.size_bytes, total_file_size)
            if new_size != inode.size_bytes:
                self._wal.append("UPDATE_SIZE", {"path": path, "size_bytes": new_size})
                inode.size_bytes = new_size

    def get_read_plan(self, path: str, chunk_index: int) -> ChunkReadPlan:
        path = self._normalize_path(path)
        now = self._clock.now_ms()
        with self._lock:
            inode = self._inodes.get(path)
            if inode is None or inode.inode_type != InodeType.FILE:
                raise PathNotFoundError(path)
            if chunk_index < 0 or chunk_index >= len(inode.chunk_ids):
                raise InvalidOperationError(f"Chunk index {chunk_index} out of range for {path}")
            cid = inode.chunk_ids[chunk_index]
            cmeta = self._chunks[cid]
            healthy = tuple(
                nid
                for nid in sorted(cmeta.replica_node_ids)
                if nid in self._nodes
                and self._nodes[nid].alive
                and (now - self._nodes[nid].last_heartbeat_ms) <= self._heartbeat_timeout_ms
            )
            if not healthy:
                raise NoHealthyReplicasError(f"No live replicas for chunk {cid}")
            return ChunkReadPlan(
                chunk_id=cid,
                version=cmeta.version,
                replica_node_ids=healthy,
                chunk_size_bytes=inode.chunk_size_bytes,
            )

    # ---- Heartbeats, Block Reports, GC & Self-Healing ----

    def heartbeat(
        self,
        node_id: str,
        rack_id: str,
        used_bytes: int,
        reported_chunks: Dict[int, int],
    ) -> HeartbeatResponse:
        now = self._clock.now_ms()
        with self._lock:
            info = self._nodes.get(node_id)
            if info is None:
                info = NodeInfo(
                    node_id=node_id,
                    rack_id=rack_id,
                    last_heartbeat_ms=now,
                    alive=True,
                    used_bytes=used_bytes,
                )
                self._nodes[node_id] = info
            else:
                info.alive = True
                info.last_heartbeat_ms = now
                info.used_bytes = used_bytes

            # Remove node from any chunk it stopped reporting (e.g., local corruption)
            prev_cids = set(info.reported_chunks.keys())
            curr_cids = set(reported_chunks.keys())
            for dropped_cid in prev_cids - curr_cids:
                if dropped_cid in self._chunks:
                    self._chunks[dropped_cid].replica_node_ids.discard(node_id)
            info.reported_chunks = dict(reported_chunks)

            stale_chunks: List[int] = []
            delete_chunks: List[int] = []
            queued_deletes = self._pending_deletions.pop(node_id, set())

            for cid, reported_ver in reported_chunks.items():
                cmeta = self._chunks.get(cid)
                if cmeta is None or cid in queued_deletes:
                    # Orphaned or excess replica scheduled for reclamation
                    delete_chunks.append(cid)
                    if cmeta is not None:
                        cmeta.replica_node_ids.discard(node_id)
                elif reported_ver < cmeta.version:
                    # Stale replica detected! Do NOT add to live replica_node_ids
                    cmeta.replica_node_ids.discard(node_id)
                    stale_chunks.append(cid)
                else:
                    cmeta.replica_node_ids.add(node_id)

            tasks = tuple(self._pending_replications.pop(node_id, []))
            for qcid in queued_deletes:
                if qcid not in delete_chunks:
                    delete_chunks.append(qcid)
            return HeartbeatResponse(
                stale_chunk_ids=tuple(stale_chunks),
                delete_chunk_ids=tuple(delete_chunks),
                replication_tasks=tasks,
            )

    def detect_dead_nodes_and_schedule_healing(self) -> int:
        """Marks timed-out nodes dead, reaps expired trash, and queues prioritized healing."""
        now = self._clock.now_ms()
        scheduled_count = 0
        with self._lock:
            # 1. Detect dead ChunkServers and strip their soft-state chunk mappings
            for info in self._nodes.values():
                if info.alive and (now - info.last_heartbeat_ms) > self._heartbeat_timeout_ms:
                    info.alive = False
                    for cid in list(info.reported_chunks.keys()):
                        if cid in self._chunks:
                            self._chunks[cid].replica_node_ids.discard(info.node_id)

            # 2. Reap expired tombstones from trash
            expired_keys = [
                k
                for k, inode in self._trash.items()
                if inode.deleted_at_ms is not None
                and (now - inode.deleted_at_ms) >= self._trash_retention_ms
            ]
            for k in expired_keys:
                inode = self._trash.pop(k)
                self._wal.append("PURGE_TOMBSTONE", {"chunk_ids": inode.chunk_ids})
                for cid in inode.chunk_ids:
                    self._chunks.pop(cid, None)

            # 3. Prioritize under-replicated chunks (1 replica -> highest urgency!)
            active_chunk_targets: List[Tuple[int, int, int, ChunkMeta]] = []
            for inode in self._inodes.values():
                if inode.inode_type != InodeType.FILE:
                    continue
                for cid in inode.chunk_ids:
                    cmeta = self._chunks.get(cid)
                    if cmeta is None:
                        continue
                    live_set = {
                        nid
                        for nid in cmeta.replica_node_ids
                        if nid in self._nodes and self._nodes[nid].alive
                    }
                    deficit = inode.replication_factor - len(live_set)
                    if deficit > 0 and live_set:
                        active_chunk_targets.append((len(live_set), deficit, cid, cmeta))
                    elif deficit < 0:
                        # Trim excess replicas while keeping rack diversity
                        excess = -deficit
                        rack_counts: Dict[str, int] = defaultdict(int)
                        for nid in live_set:
                            rack_counts[self._nodes[nid].rack_id] += 1
                        ordered = sorted(
                            live_set,
                            key=lambda nid: (
                                -rack_counts[self._nodes[nid].rack_id],
                                -self._nodes[nid].used_bytes,
                                nid,
                            ),
                        )
                        for drop_nid in ordered[:excess]:
                            cmeta.replica_node_ids.discard(drop_nid)
                            self._pending_deletions[drop_nid].add(cid)
                            rack_counts[self._nodes[drop_nid].rack_id] -= 1

            # Sort ascending by current live count (1-replica chunks first)
            active_chunk_targets.sort(key=lambda item: item[0])

            for _, deficit, cid, cmeta in active_chunk_targets:
                live_sources = sorted(
                    nid
                    for nid in cmeta.replica_node_ids
                    if nid in self._nodes and self._nodes[nid].alive
                )
                already_queued = {
                    nid
                    for nid, tasks in self._pending_replications.items()
                    for (t_cid, _, _) in tasks
                    if t_cid == cid
                }
                exclude = set(live_sources) | already_queued
                try:
                    targets = self._select_rack_aware_nodes(deficit, exclude_nodes=exclude)
                except InsufficientNodesError:
                    continue
                src_id = live_sources[0]
                for target in targets:
                    self._pending_replications[target.node_id].append(
                        (cid, cmeta.version, src_id)
                    )
                    scheduled_count += 1
        return scheduled_count

    # ---- Checkpoint & Crash Recovery ----

    def create_checkpoint(self) -> int:
        with self._lock:
            snap = MetadataSnapshot(
                wal_seq_id=self._wal.current_seq_id,
                next_inode_id=self._next_inode_id,
                next_chunk_id=self._next_chunk_id,
                inodes=self._inodes,
                chunks=self._chunks,
            )
            self._wal.save_checkpoint(snap)
            return snap.wal_seq_id

    @classmethod
    def recover_from_wal(
        cls,
        clock: ClockSource,
        wal: MetadataWAL,
        default_chunk_size: int = 1024,
        default_rf: int = 3,
        lease_duration_ms: int = 60_000,
        heartbeat_timeout_ms: int = 30_000,
        trash_retention_ms: int = 60_000,
    ) -> "MetadataService":
        """Rebuilds a fresh MetadataService after a Master crash using Snapshot + WAL."""
        svc = cls(
            clock=clock,
            wal=wal,
            default_chunk_size=default_chunk_size,
            default_rf=default_rf,
            lease_duration_ms=lease_duration_ms,
            heartbeat_timeout_ms=heartbeat_timeout_ms,
            trash_retention_ms=trash_retention_ms,
        )
        snap, tail = wal.load_recovery_state()
        if snap is not None:
            svc._next_inode_id = snap.next_inode_id
            svc._next_chunk_id = snap.next_chunk_id
            svc._inodes = snap.inodes
            svc._chunks = snap.chunks

        for rec in tail:
            op = rec.op_type
            p = rec.payload
            if op == "MKDIR":
                node = Inode(inode_id=p["inode_id"], path=p["path"], inode_type=InodeType.DIR)
                svc._inodes[p["path"]] = node
                svc._inodes[p["parent"]].children.add(p["name"])
                svc._next_inode_id = max(svc._next_inode_id, p["inode_id"])
            elif op == "CREATE_FILE":
                node = Inode(
                    inode_id=p["inode_id"],
                    path=p["path"],
                    inode_type=InodeType.FILE,
                    replication_factor=p["rf"],
                    chunk_size_bytes=p["chunk_size"],
                )
                svc._inodes[p["path"]] = node
                svc._inodes[p["parent"]].children.add(p["name"])
                svc._next_inode_id = max(svc._next_inode_id, p["inode_id"])
            elif op == "RENAME":
                src_p, src_n = svc._split_parent(p["src"])
                dst_p, dst_n = svc._split_parent(p["dst"])
                svc._apply_rename(p["src"], p["dst"], src_p, src_n, dst_p, dst_n)
            elif op == "DELETE_FILE":
                parent_p, child_n = svc._split_parent(p["path"])
                svc._inodes[parent_p].children.discard(child_n)
                node = svc._inodes.pop(p["path"])
                node.deleted = True
                node.deleted_at_ms = p["deleted_at_ms"]
                svc._trash[f"{p['path']}#{node.inode_id}"] = node
            elif op == "ALLOC_CHUNK":
                inode = svc._inodes[p["path"]]
                cid = p["chunk_id"]
                inode.chunk_ids.append(cid)
                svc._chunks[cid] = ChunkMeta(
                    chunk_id=cid,
                    inode_id=inode.inode_id,
                    chunk_index=p["chunk_index"],
                    version=1,
                )
                svc._next_chunk_id = max(svc._next_chunk_id, cid)
            elif op == "BUMP_CHUNK_VERSION":
                if p["chunk_id"] in svc._chunks:
                    svc._chunks[p["chunk_id"]].version = p["version"]
            elif op == "UPDATE_SIZE":
                if p["path"] in svc._inodes:
                    svc._inodes[p["path"]].size_bytes = p["size_bytes"]
            elif op == "PURGE_TOMBSTONE":
                for cid in p["chunk_ids"]:
                    svc._chunks.pop(cid, None)
        return svc


# ---------------------------------------------------------------------------
# 5. DFSClient SDK (Control/Data Split + Caching + Failover)
# ---------------------------------------------------------------------------

class DFSClient:
    """Client SDK coordinating Metadata lookups and direct ChunkServer streaming."""

    def __init__(self, metadata: MetadataService, nodes: Dict[str, ChunkServer]) -> None:
        self._meta = metadata
        self._nodes = nodes
        self._read_cache: Dict[Tuple[str, int], ChunkReadPlan] = {}

    def rebind_metadata(self, metadata: MetadataService) -> None:
        self._meta = metadata
        self._read_cache.clear()

    def write_file(self, path: str, data: bytes, offset: int = 0) -> int:
        """Writes `data` starting at `offset` across one or more chunks via 2-phase pipeline."""
        if offset < 0:
            raise ValueError("offset must be non-negative")
        inode = self._meta.stat(path)
        chunk_size = inode.chunk_size_bytes
        pos = 0
        total = len(data)
        while pos < total:
            file_offset = offset + pos
            chunk_idx = file_offset // chunk_size
            in_chunk_offset = file_offset % chunk_size
            to_write = min(chunk_size - in_chunk_offset, total - pos)
            slice_bytes = data[pos : pos + to_write]

            plan = self._meta.get_write_plan(path, chunk_idx, self._nodes)
            chain_servers = [self._nodes[nid] for nid in plan.replica_chain]
            primary = chain_servers[0]
            secondaries = chain_servers[1:]

            write_id = str(uuid.uuid4())
            # Phase 1: Pipelined data push (Client -> Primary -> Sec1 -> Sec2)
            primary.push_data(write_id, slice_bytes, secondaries)
            # Phase 2: Serialized commit coordinated by Primary
            _, new_chunk_len, _ = primary.commit_write_as_primary(
                chunk_id=plan.chunk_id,
                version=plan.version,
                write_id=write_id,
                offset=in_chunk_offset,
                secondaries=secondaries,
                max_chunk_size=chunk_size,
            )
            self._meta.update_file_size(
                path, plan.chunk_id, new_chunk_len, file_offset + to_write
            )
            self._read_cache.pop((path, chunk_idx), None)
            pos += to_write
        return total

    def append_file(self, path: str, data: bytes) -> int:
        """GFS-style atomic record append (fits within 1 chunk; pads if crossing boundary)."""
        inode = self._meta.stat(path)
        chunk_size = inode.chunk_size_bytes
        if len(data) > chunk_size:
            raise InvalidOperationError("Single atomic append cannot exceed chunk_size_bytes")

        chunk_idx = max(0, len(inode.chunk_ids) - 1)
        while True:
            plan = self._meta.get_write_plan(path, chunk_idx, self._nodes)
            chain_servers = [self._nodes[nid] for nid in plan.replica_chain]
            primary, secondaries = chain_servers[0], chain_servers[1:]

            write_id = str(uuid.uuid4())
            primary.push_data(write_id, data, secondaries)
            committed_offset, new_chunk_len, retry_next = primary.commit_write_as_primary(
                chunk_id=plan.chunk_id,
                version=plan.version,
                write_id=write_id,
                offset=None,  # Primary picks EOF offset
                secondaries=secondaries,
                max_chunk_size=chunk_size,
            )
            if retry_next:
                # Current chunk was padded to chunk_size; allocate/try next chunk
                self._meta.update_file_size(
                    path, plan.chunk_id, new_chunk_len, (chunk_idx + 1) * chunk_size
                )
                chunk_idx += 1
                continue

            total_offset = chunk_idx * chunk_size + committed_offset
            self._meta.update_file_size(
                path, plan.chunk_id, new_chunk_len, total_offset + len(data)
            )
            self._read_cache.pop((path, chunk_idx), None)
            return total_offset

    def read_file(self, path: str, offset: int = 0, length: Optional[int] = None) -> bytes:
        inode = self._meta.stat(path)
        if offset >= inode.size_bytes:
            return b""
        remaining = inode.size_bytes - offset if length is None else min(length, inode.size_bytes - offset)
        chunk_size = inode.chunk_size_bytes

        out = bytearray()
        cur_offset = offset
        while remaining > 0:
            chunk_idx = cur_offset // chunk_size
            in_chunk_offset = cur_offset % chunk_size
            to_read = min(chunk_size - in_chunk_offset, remaining)

            plan = self._read_cache.get((path, chunk_idx))
            if plan is None:
                plan = self._meta.get_read_plan(path, chunk_idx)
                self._read_cache[(path, chunk_idx)] = plan

            chunk_bytes = self._read_with_failover(path, chunk_idx, plan, in_chunk_offset, to_read)
            out.extend(chunk_bytes)
            cur_offset += len(chunk_bytes)
            remaining -= len(chunk_bytes)
            if len(chunk_bytes) < to_read:
                break
        return bytes(out)

    def _read_with_failover(
        self,
        path: str,
        chunk_idx: int,
        plan: ChunkReadPlan,
        in_chunk_offset: int,
        to_read: int,
    ) -> bytes:
        for attempt in range(2):
            for nid in plan.replica_node_ids:
                srv = self._nodes.get(nid)
                if srv is None:
                    continue
                try:
                    return srv.read_chunk(plan.chunk_id, plan.version, in_chunk_offset, to_read)
                except (ConnectionError, ChunkCorruptedError, StaleChunkVersionError):
                    continue
            # Refresh metadata cache once before failing
            self._read_cache.pop((path, chunk_idx), None)
            if attempt == 0:
                plan = self._meta.get_read_plan(path, chunk_idx)
                self._read_cache[(path, chunk_idx)] = plan
        raise NoHealthyReplicasError(
            f"All replicas failed for {path} chunk {chunk_idx} (id={plan.chunk_id})"
        )


# ---------------------------------------------------------------------------
# 6. Cluster Helper & Verification Test Suite
# ---------------------------------------------------------------------------

def build_test_cluster(
    num_racks: int = 3, nodes_per_rack: int = 2, chunk_size: int = 128, block_size: int = 32
) -> Tuple[SimulatedMonotonicClock, MetadataService, Dict[str, ChunkServer], DFSClient]:
    clock = SimulatedMonotonicClock()
    meta = MetadataService(
        clock=clock,
        default_chunk_size=chunk_size,
        default_rf=3,
        lease_duration_ms=30_000,
        heartbeat_timeout_ms=10_000,
        trash_retention_ms=20_000,
    )
    nodes: Dict[str, ChunkServer] = {}
    for r in range(1, num_racks + 1):
        rack_id = f"rack-{r}"
        for n in range(1, nodes_per_rack + 1):
            node_id = f"cs-r{r}-n{n}"
            srv = ChunkServer(node_id=node_id, rack_id=rack_id, clock=clock, block_size_bytes=block_size)
            nodes[node_id] = srv
            srv.send_heartbeat(meta)
    client = DFSClient(meta, nodes)
    return clock, meta, nodes, client


def send_heartbeats_only(meta: MetadataService, nodes: Dict[str, ChunkServer]) -> None:
    """Delivers heartbeats for online nodes without running replication tasks."""
    for srv in nodes.values():
        if srv.is_online:
            srv.send_heartbeat(meta)


def sync_all_heartbeats(meta: MetadataService, nodes: Dict[str, ChunkServer]) -> None:
    """Runs one round of heartbeats and executes any scheduled replication tasks."""
    tasks_to_run: List[Tuple[ChunkServer, int, int, str]] = []
    for srv in nodes.values():
        if not srv.is_online:
            continue
        resp = srv.send_heartbeat(meta)
        for cid, ver, src_id in resp.replication_tasks:
            tasks_to_run.append((srv, cid, ver, src_id))
    for target_srv, cid, ver, src_id in tasks_to_run:
        target_srv.replicate_from(cid, ver, nodes[src_id])
        target_srv.send_heartbeat(meta)


def advance_with_heartbeats(
    clock: SimulatedMonotonicClock,
    meta: MetadataService,
    nodes: Dict[str, ChunkServer],
    total_ms: int,
    step_ms: int = 5_000,
) -> None:
    """Advances simulated time while keeping online ChunkServers' heartbeats fresh."""
    remaining = total_ms
    while remaining > 0:
        dt = min(step_ms, remaining)
        clock.advance(dt)
        remaining -= dt
        send_heartbeats_only(meta, nodes)


def run_tests() -> None:
    # 1. Namespace, Multi-Chunk Write/Read, and Rack-Aware Placement
    clock, meta, nodes, client = build_test_cluster()
    meta.mkdir("/datasets")
    meta.create_file("/datasets/events.bin", replication_factor=3, chunk_size_bytes=128)
    payload = bytes((i % 251) for i in range(320))  # Spans 3 chunks (128 + 128 + 64)
    written = client.write_file("/datasets/events.bin", payload)
    assert written == 320
    assert client.read_file("/datasets/events.bin") == payload
    assert client.read_file("/datasets/events.bin", offset=100, length=160) == payload[100:260]

    inode = meta.stat("/datasets/events.bin")
    assert len(inode.chunk_ids) == 3
    for idx in range(3):
        plan = meta.get_read_plan("/datasets/events.bin", idx)
        racks = {nodes[nid].rack_id for nid in plan.replica_node_ids}
        assert len(plan.replica_node_ids) == 3
        assert len(racks) == 3, f"Expected 3 distinct racks, got {racks}"
    print("[PASS] 1. Multi-chunk write/read & 3-rack replica diversity")

    # 2. Stale Replica Version Fencing (Node goes offline during write, rejoins later)
    plan0 = meta.get_read_plan("/datasets/events.bin", 0)
    lagging_node_id = plan0.replica_node_ids[-1]
    nodes[lagging_node_id].set_online(False)
    # Advance past 30s lease + 10s heartbeat timeout while keeping healthy nodes alive
    advance_with_heartbeats(clock, meta, nodes, total_ms=35_000)
    meta.detect_dead_nodes_and_schedule_healing()

    patch = b"PATCHED_HEADER!"
    client.write_file("/datasets/events.bin", patch, offset=0)
    assert client.read_file("/datasets/events.bin", offset=0, length=len(patch)) == patch

    # Bring lagging node back online with old ChunkVersion
    old_ver = nodes[lagging_node_id].get_local_chunk_version(plan0.chunk_id)
    assert old_ver is not None
    nodes[lagging_node_id].set_online(True)
    resp = nodes[lagging_node_id].send_heartbeat(meta)
    assert plan0.chunk_id in resp.stale_chunk_ids, "Stale chunk should be rejected and deleted!"
    assert nodes[lagging_node_id].get_local_chunk_version(plan0.chunk_id) is None
    print("[PASS] 2. ChunkVersion fencing detects & purges stale replica on rejoin")

    # 3. Silent Bit-Rot Detection (CRC32) + Read Failover + Self-Healing
    sync_all_heartbeats(meta, nodes)
    meta.detect_dead_nodes_and_schedule_healing()
    sync_all_heartbeats(meta, nodes)

    plan1 = meta.get_read_plan("/datasets/events.bin", 1)
    assert len(plan1.replica_node_ids) == 3
    victim_id = plan1.replica_node_ids[0]
    nodes[victim_id].corrupt_byte_for_test(plan1.chunk_id, offset=5)
    # Scrub or read detects bit-rot; client transparently fails over to replica #2
    client._read_cache.clear()
    read_back = client.read_file("/datasets/events.bin", offset=128, length=128)
    assert read_back == payload[128:256]

    # Heartbeat omits corrupted chunk -> Metadata schedules healing -> replica restored
    sync_all_heartbeats(meta, nodes)
    healed_count = meta.detect_dead_nodes_and_schedule_healing()
    assert healed_count >= 1
    sync_all_heartbeats(meta, nodes)
    healed_plan1 = meta.get_read_plan("/datasets/events.bin", 1)
    assert len(healed_plan1.replica_node_ids) == 3
    print("[PASS] 3. CRC32 bit-rot detection, read failover & automatic healing")

    # 4. Node Failure & Prioritized Re-Replication
    dead_id = "cs-r1-n1"
    nodes[dead_id].set_online(False)
    advance_with_heartbeats(clock, meta, nodes, total_ms=12_000)
    scheduled = meta.detect_dead_nodes_and_schedule_healing()
    assert scheduled >= 1
    sync_all_heartbeats(meta, nodes)
    for idx in range(3):
        p = meta.get_read_plan("/datasets/events.bin", idx)
        assert dead_id not in p.replica_node_ids
        assert len(p.replica_node_ids) == 3
    print("[PASS] 4. Node failure detection & automatic re-replication to RF=3")

    # 5. Atomic RecordAppend with Chunk-Boundary Padding & Concurrent Writers
    meta.create_file("/datasets/stream.log", replication_factor=3, chunk_size_bytes=100)
    off1 = client.append_file("/datasets/stream.log", b"A" * 60)
    off2 = client.append_file("/datasets/stream.log", b"B" * 60)  # Exceeds 100 -> pads & spills!
    assert off1 == 0
    assert off2 == 100
    assert client.read_file("/datasets/stream.log", 0, 60) == b"A" * 60
    assert client.read_file("/datasets/stream.log", 100, 60) == b"B" * 60
    print("[PASS] 5. Atomic RecordAppend with boundary padding")

    # 6. Metadata WAL + Checkpoint Crash Recovery + Soft-State Block Report Rebuild
    meta.create_checkpoint()
    meta.rename("/datasets/stream.log", "/datasets/stream_v2.log")
    meta.create_file("/datasets/post_ckpt.txt", replication_factor=3, chunk_size_bytes=128)
    client.write_file("/datasets/post_ckpt.txt", b"after-checkpoint-wal-entry")

    # Simulate Master crash: rebuild MetadataService strictly from WAL + Checkpoint
    recovered_meta = MetadataService.recover_from_wal(
        clock=clock,
        wal=meta._wal,
        default_chunk_size=128,
        default_rf=3,
        lease_duration_ms=30_000,
        heartbeat_timeout_ms=10_000,
        trash_retention_ms=20_000,
    )
    client.rebind_metadata(recovered_meta)
    # Before heartbeats, recovered Metadata knows inodes/chunks/versions, NOT replica locations
    sync_all_heartbeats(recovered_meta, nodes)
    assert "stream_v2.log" in recovered_meta.list_dir("/datasets")
    assert "stream.log" not in recovered_meta.list_dir("/datasets")
    assert client.read_file("/datasets/post_ckpt.txt") == b"after-checkpoint-wal-entry"
    assert client.read_file("/datasets/events.bin", 0, len(patch)) == patch
    print("[PASS] 6. Metadata Snapshot + WAL recovery & soft-state location rebuild")

    # 7. Lazy Delete Tombstone & Asynchronous Orphan Chunk GC
    recovered_meta.delete_file("/datasets/post_ckpt.txt")
    assert "post_ckpt.txt" not in recovered_meta.list_dir("/datasets")
    advance_with_heartbeats(clock, recovered_meta, nodes, total_ms=25_000)  # Past trash retention
    recovered_meta.detect_dead_nodes_and_schedule_healing()
    # Next heartbeat delivers delete_chunk_ids to ChunkServers
    deleted_ack = 0
    for srv in nodes.values():
        if srv.is_online:
            resp = srv.send_heartbeat(recovered_meta)
            deleted_ack += len(resp.delete_chunk_ids)
    assert deleted_ack >= 3
    print("[PASS] 7. Lazy delete tombstones & orphan chunk garbage collection")


if __name__ == "__main__":
    run_tests()
    print("\nAll Distributed File System LLD tests passed successfully!")
