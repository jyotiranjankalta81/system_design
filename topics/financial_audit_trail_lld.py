"""
Financial Audit Trail (Immutability, Merkle Proofs & Crypto-Shredding) - LLD Reference
=====================================================================================
Python 3 Standard Library Only.

Key Architectural & Compliance Invariants Implemented:
1. Append-Only Partitioned Hash Chain:
   - Each partition maintains gapless seq_no (1, 2, 3...) and SHA-256 chain `prev_hash -> event_hash`.
   - `event_hash` commits to structural fields + `pii_key_id` + `encrypted_pii_b64` (ciphertext).
2. GDPR Crypto-Shredding Without Breaking Hash Chains:
   - Per-subject 256-bit DEKs stored in isolated `KeyVault`.
   - Authenticated encryption (CTR keystream via HMAC/SHA-256 + Encrypt-then-MAC tag in stdlib).
   - Calling `shred_subject_key(subject_id)` permanently deletes the DEK so PII becomes
     unrecoverable ("[SHREDDED_GDPR]"), while every historical hash chain and Merkle proof
     remains 100% mathematically valid!
3. Binary Merkle Tree with Domain Separation:
   - Leaf: SHA256(0x00 || event_hash_bytes), Node: SHA256(0x01 || left || right)
   - Generates O(log N) inclusion proofs and verifies them independently.
4. WORM Storage (`COMPLIANCE` Retention Lock) + External Trust Anchor:
   - Prevents overwriting or deleting sealed segments before `retain_until_ns`.
   - Anchors signed segment Merkle roots in an isolated Trust Anchor.
5. PCI-DSS Ingress Sanitizer:
   - Automatically masks Luhn-valid PAN numbers and redacts forbidden fields (CVV/PIN).
6. Secondary Inverted Query Index & Verifiable Auditor Export Bundles.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# Exceptions & Enums
# ---------------------------------------------------------------------------

class AuditError(Exception):
    """Base exception for Financial Audit Trail errors."""


class WORMViolationError(AuditError):
    """Raised when attempting to overwrite or delete a WORM-locked segment."""


class TamperDetectedError(AuditError):
    """Raised when hash chain, Merkle proof, or anchor verification fails."""


class InvalidAmountError(AuditError):
    """Raised when non-integer minor units are supplied."""


class ComplianceStandard(str, Enum):
    SOX = "SOX"
    PCI_DSS = "PCI_DSS"
    GDPR = "GDPR"


# ---------------------------------------------------------------------------
# PCI-DSS Sanitizer (PAN Luhn Detection & Forbidden Field Redaction)
# ---------------------------------------------------------------------------

class PCIDSSSanitizer:
    """Masks cardholder PANs and strips forbidden sensitive auth data (CVV/PIN) at ingress."""

    _FORBIDDEN_KEYS = frozenset({"cvv", "cvv2", "cvc", "pin", "track1", "track2", "password", "secret"})
    _PAN_CANDIDATE_RE = re.compile(r"\b(?:\d[ -]*?){13,19}\b")

    @staticmethod
    def _luhn_valid(digits: str) -> bool:
        total = 0
        alt = False
        for ch in reversed(digits):
            d = ord(ch) - 48
            if alt:
                d *= 2
                if d > 9:
                    d -= 9
            total += d
            alt = not alt
        return total % 10 == 0

    @classmethod
    def sanitize_string(cls, text: str) -> str:
        def _repl(match: re.Match[str]) -> str:
            raw = match.group(0)
            digits = "".join(c for c in raw if c.isdigit())
            if 13 <= len(digits) <= 19 and cls._luhn_valid(digits):
                return f"{digits[:6]}{'*' * (len(digits) - 10)}{digits[-4:]}"
            return raw

        return cls._PAN_CANDIDATE_RE.sub(_repl, text)

    @classmethod
    def sanitize_dict(cls, data: Dict[str, Any]) -> Dict[str, Any]:
        cleaned: Dict[str, Any] = {}
        for k, v in data.items():
            if k.lower() in cls._FORBIDDEN_KEYS:
                cleaned[k] = "[REDACTED_PCI]"
            elif isinstance(v, str):
                cleaned[k] = cls.sanitize_string(v)
            elif isinstance(v, dict):
                cleaned[k] = cls.sanitize_dict(v)
            else:
                cleaned[k] = v
        return cleaned


# ---------------------------------------------------------------------------
# Key Vault & Authenticated Envelope Encryption (Pure Stdlib)
# ---------------------------------------------------------------------------

class KeyVault:
    """
    Isolated per-subject Data Encryption Key (DEK) vault supporting GDPR Crypto-Shredding.
    Uses stdlib SHA-256 CTR-mode keystream + HMAC-SHA256 (Encrypt-then-MAC) for authenticated
    encryption so zero third-party crypto packages are required.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._deks: Dict[str, Tuple[str, bytes]] = {}  # subject_id -> (key_id, 32-byte DEK)
        self._shredded_key_ids: Set[str] = set()

    def get_or_create_dek(self, subject_id: str) -> Tuple[str, bytes]:
        with self._lock:
            existing = self._deks.get(subject_id)
            if existing is not None:
                return existing
            key_id = f"dek_{subject_id}_{uuid.uuid4().hex[:8]}"
            key_bytes = secrets.token_bytes(32)
            self._deks[subject_id] = (key_id, key_bytes)
            return key_id, key_bytes

    @staticmethod
    def _derive_stream_block(enc_key: bytes, nonce: bytes, counter: int) -> bytes:
        return hashlib.sha256(enc_key + nonce + counter.to_bytes(8, "big")).digest()

    @classmethod
    def _encrypt_with_key(cls, key_bytes: bytes, plaintext: bytes) -> str:
        enc_key = hashlib.sha256(b"enc:" + key_bytes).digest()
        mac_key = hashlib.sha256(b"mac:" + key_bytes).digest()
        nonce = secrets.token_bytes(16)

        ciphertext = bytearray(len(plaintext))
        offset = 0
        counter = 0
        while offset < len(plaintext):
            block = cls._derive_stream_block(enc_key, nonce, counter)
            chunk = plaintext[offset : offset + 32]
            for i, b in enumerate(chunk):
                ciphertext[offset + i] = b ^ block[i]
            offset += 32
            counter += 1

        tag = hmac.new(mac_key, nonce + bytes(ciphertext), hashlib.sha256).digest()
        blob = nonce + tag + bytes(ciphertext)
        return base64.b64encode(blob).decode("ascii")

    @classmethod
    def _decrypt_with_key(cls, key_bytes: bytes, encoded_b64: str) -> bytes:
        blob = base64.b64decode(encoded_b64.encode("ascii"))
        if len(blob) < 48:
            raise TamperDetectedError("Corrupted ciphertext envelope")
        nonce = blob[:16]
        tag = blob[16:48]
        ciphertext = blob[48:]

        enc_key = hashlib.sha256(b"enc:" + key_bytes).digest()
        mac_key = hashlib.sha256(b"mac:" + key_bytes).digest()
        expected_tag = hmac.new(mac_key, nonce + ciphertext, hashlib.sha256).digest()
        if not hmac.compare_digest(tag, expected_tag):
            raise TamperDetectedError("Ciphertext MAC verification failed")

        plaintext = bytearray(len(ciphertext))
        offset = 0
        counter = 0
        while offset < len(ciphertext):
            block = cls._derive_stream_block(enc_key, nonce, counter)
            chunk = ciphertext[offset : offset + 32]
            for i, b in enumerate(chunk):
                plaintext[offset + i] = b ^ block[i]
            offset += 32
            counter += 1
        return bytes(plaintext)

    def encrypt_pii(self, subject_id: str, pii_payload: Dict[str, Any]) -> Tuple[str, str]:
        key_id, key_bytes = self.get_or_create_dek(subject_id)
        sanitized = PCIDSSSanitizer.sanitize_dict(pii_payload)
        raw = json.dumps(sanitized, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return key_id, self._encrypt_with_key(key_bytes, raw)

    def decrypt_pii(self, subject_id: str, key_id: str, encrypted_pii_b64: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._deks.get(subject_id)
            if entry is None or entry[0] != key_id or key_id in self._shredded_key_ids:
                return None  # Key destroyed via GDPR Crypto-Shredding!
            key_bytes = entry[1]
        raw = self._decrypt_with_key(key_bytes, encrypted_pii_b64)
        return json.loads(raw.decode("utf-8"))

    def shred_subject_key(self, subject_id: str) -> Optional[str]:
        """Irreversibly destroys the subject's DEK."""
        with self._lock:
            entry = self._deks.pop(subject_id, None)
            if entry is None:
                return None
            key_id, _ = entry
            self._shredded_key_ids.add(key_id)
            return key_id


# ---------------------------------------------------------------------------
# Binary Merkle Tree (Domain-Separated) & Proofs
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class MerkleProofStep:
    sibling_hash_hex: str
    sibling_is_left: bool


@dataclass(frozen=True)
class MerkleProof:
    event_id: str
    segment_id: str
    leaf_index: int
    event_hash_hex: str
    steps: Tuple[MerkleProofStep, ...]
    merkle_root_hex: str


class MerkleTree:
    """
    Domain-separated binary SHA-256 Merkle Tree:
    - leaf_node = SHA256(0x00 || raw_event_hash_bytes)
    - inner_node = SHA256(0x01 || left_bytes || right_bytes)
    """

    def __init__(self, event_hashes_hex: Sequence[str]) -> None:
        if not event_hashes_hex:
            raise AuditError("Cannot build MerkleTree from empty event list")
        self.leaves: List[bytes] = [
            hashlib.sha256(b"\x00" + bytes.fromhex(h)).digest() for h in event_hashes_hex
        ]
        self._levels: List[List[bytes]] = [self.leaves]
        self._build()

    def _build(self) -> None:
        cur = self.leaves
        while len(cur) > 1:
            nxt: List[bytes] = []
            for i in range(0, len(cur), 2):
                left = cur[i]
                right = cur[i + 1] if i + 1 < len(cur) else cur[i]
                nxt.append(hashlib.sha256(b"\x01" + left + right).digest())
            self._levels.append(nxt)
            cur = nxt

    @property
    def root_hex(self) -> str:
        return self._levels[-1][0].hex()

    def get_proof(self, leaf_index: int) -> Tuple[MerkleProofStep, ...]:
        if leaf_index < 0 or leaf_index >= len(self.leaves):
            raise IndexError(f"leaf_index {leaf_index} out of bounds")
        steps: List[MerkleProofStep] = []
        idx = leaf_index
        for level in self._levels[:-1]:
            if idx % 2 == 0:
                sib_idx = idx + 1 if idx + 1 < len(level) else idx
                steps.append(MerkleProofStep(sibling_hash_hex=level[sib_idx].hex(), sibling_is_left=False))
            else:
                sib_idx = idx - 1
                steps.append(MerkleProofStep(sibling_hash_hex=level[sib_idx].hex(), sibling_is_left=True))
            idx //= 2
        return tuple(steps)

    @staticmethod
    def verify_proof(event_hash_hex: str, steps: Sequence[MerkleProofStep], expected_root_hex: str) -> bool:
        cur = hashlib.sha256(b"\x00" + bytes.fromhex(event_hash_hex)).digest()
        for step in steps:
            sib = bytes.fromhex(step.sibling_hash_hex)
            if step.sibling_is_left:
                cur = hashlib.sha256(b"\x01" + sib + cur).digest()
            else:
                cur = hashlib.sha256(b"\x01" + cur + sib).digest()
        return hmac.compare_digest(cur.hex(), expected_root_hex)


# ---------------------------------------------------------------------------
# Audit Event, WORM Segment, External Trust Anchor & Query Index
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class AuditEvent:
    event_id: str
    partition_id: str
    seq_no: int
    timestamp_ns: int
    actor_id: str
    actor_role: str
    action: str
    resource_type: str
    resource_id: str
    subject_id: str
    amount_minor: Optional[int]
    currency: Optional[str]
    trace_id: str
    before_state: Dict[str, Any]
    after_state: Dict[str, Any]
    pii_key_id: str
    encrypted_pii_b64: str
    prev_hash: str
    event_hash: str

    def compute_expected_hash(self) -> str:
        """
        Commits to immutable structural fields + pii_key_id + ciphertext (`encrypted_pii_b64`).
        Never hashes plaintext PII, allowing safe GDPR crypto-shredding!
        """
        canonical = {
            "event_id": self.event_id,
            "partition_id": self.partition_id,
            "seq_no": self.seq_no,
            "timestamp_ns": self.timestamp_ns,
            "actor_id": self.actor_id,
            "actor_role": self.actor_role,
            "action": self.action,
            "resource_type": self.resource_type,
            "resource_id": self.resource_id,
            "subject_id": self.subject_id,
            "amount_minor": self.amount_minor,
            "currency": self.currency,
            "trace_id": self.trace_id,
            "before_state": self.before_state,
            "after_state": self.after_state,
            "pii_key_id": self.pii_key_id,
            "encrypted_pii_b64": self.encrypted_pii_b64,
            "prev_hash": self.prev_hash,
        }
        encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class SealedSegment:
    segment_id: str
    partition_id: str
    start_seq: int
    end_seq: int
    prev_segment_last_hash: str
    merkle_root: str
    anchor_signature: str
    retain_until_ns: int
    sealed_at_ns: int
    events: Tuple[AuditEvent, ...]


@dataclass(frozen=True)
class AnchorRecord:
    segment_id: str
    partition_id: str
    start_seq: int
    end_seq: int
    merkle_root: str
    signature_hex: str
    anchored_at_ns: int


class ExternalTrustAnchor:
    """Simulates an isolated HSM-signed cross-account WORM / TSA root anchor."""

    def __init__(self, signing_secret: Optional[bytes] = None) -> None:
        self._secret = signing_secret or secrets.token_bytes(32)
        self._lock = threading.Lock()
        self._anchors: Dict[str, AnchorRecord] = {}

    def sign_and_anchor(
        self,
        segment_id: str,
        partition_id: str,
        start_seq: int,
        end_seq: int,
        merkle_root: str,
    ) -> AnchorRecord:
        msg = f"{segment_id}|{partition_id}|{start_seq}|{end_seq}|{merkle_root}".encode("utf-8")
        sig = hmac.new(self._secret, msg, hashlib.sha256).hexdigest()
        rec = AnchorRecord(
            segment_id=segment_id,
            partition_id=partition_id,
            start_seq=start_seq,
            end_seq=end_seq,
            merkle_root=merkle_root,
            signature_hex=sig,
            anchored_at_ns=time.time_ns(),
        )
        with self._lock:
            if segment_id in self._anchors:
                raise WORMViolationError(f"Segment {segment_id!r} already anchored")
            self._anchors[segment_id] = rec
        return rec

    def verify_anchor(self, segment: SealedSegment) -> bool:
        with self._lock:
            anc = self._anchors.get(segment.segment_id)
        if anc is None:
            return False
        if anc.merkle_root != segment.merkle_root:
            return False
        msg = (
            f"{segment.segment_id}|{segment.partition_id}|"
            f"{segment.start_seq}|{segment.end_seq}|{segment.merkle_root}"
        ).encode("utf-8")
        expected_sig = hmac.new(self._secret, msg, hashlib.sha256).hexdigest()
        return hmac.compare_digest(anc.signature_hex, expected_sig) and hmac.compare_digest(
            segment.anchor_signature, expected_sig
        )


class WORMStorage:
    """Enforces S3 Object Lock COMPLIANCE semantics: no overwrite or delete before retain_until_ns."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._segments: Dict[str, SealedSegment] = {}

    def put_worm(self, segment: SealedSegment) -> None:
        with self._lock:
            if segment.segment_id in self._segments:
                raise WORMViolationError(
                    f"WORM COMPLIANCE Violation: cannot overwrite sealed segment {segment.segment_id!r}"
                )
            self._segments[segment.segment_id] = segment

    def get_segment(self, segment_id: str) -> SealedSegment:
        with self._lock:
            return self._segments[segment_id]

    def delete_segment(self, segment_id: str, current_ns: Optional[int] = None) -> None:
        now = current_ns if current_ns is not None else time.time_ns()
        with self._lock:
            seg = self._segments.get(segment_id)
            if seg is None:
                return
            if now < seg.retain_until_ns:
                raise WORMViolationError(
                    f"WORM COMPLIANCE Violation: segment {segment_id!r} locked until {seg.retain_until_ns}"
                )
            del self._segments[segment_id]

    def tamper_segment_for_test(self, tampered: SealedSegment) -> None:
        """Test-only helper simulating raw disk/storage bit-rot or malicious storage corruption."""
        with self._lock:
            self._segments[tampered.segment_id] = tampered


class AuditQueryIndex:
    """Secondary inverted index pointing (actor, resource, trace, time) -> (segment_id, offset) or live buffer."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        # event_id -> (partition_id, seq_no, segment_id or None, index_in_container)
        self._locations: Dict[str, Tuple[str, int, Optional[str], int]] = {}
        self._by_actor: Dict[str, List[str]] = {}
        self._by_resource: Dict[str, List[str]] = {}
        self._by_trace: Dict[str, List[str]] = {}
        self._timestamps: Dict[str, int] = {}

    def index_buffered_event(self, ev: AuditEvent, buffer_idx: int) -> None:
        with self._lock:
            self._locations[ev.event_id] = (ev.partition_id, ev.seq_no, None, buffer_idx)
            self._by_actor.setdefault(ev.actor_id, []).append(ev.event_id)
            self._by_resource.setdefault(ev.resource_id, []).append(ev.event_id)
            self._by_trace.setdefault(ev.trace_id, []).append(ev.event_id)
            self._timestamps[ev.event_id] = ev.timestamp_ns

    def promote_to_segment(self, event_id: str, segment_id: str, seg_offset: int) -> None:
        with self._lock:
            part_id, seq_no, _, _ = self._locations[event_id]
            self._locations[event_id] = (part_id, seq_no, segment_id, seg_offset)

    def get_location(self, event_id: str) -> Tuple[str, int, Optional[str], int]:
        with self._lock:
            return self._locations[event_id]

    def search_ids(
        self,
        actor_id: Optional[str] = None,
        resource_id: Optional[str] = None,
        trace_id: Optional[str] = None,
        from_ns: Optional[int] = None,
        to_ns: Optional[int] = None,
    ) -> List[str]:
        with self._lock:
            sets: List[Set[str]] = []
            if actor_id is not None:
                sets.append(set(self._by_actor.get(actor_id, [])))
            if resource_id is not None:
                sets.append(set(self._by_resource.get(resource_id, [])))
            if trace_id is not None:
                sets.append(set(self._by_trace.get(trace_id, [])))

            if not sets:
                candidates = list(self._locations.keys())
            else:
                inter = sets[0]
                for s in sets[1:]:
                    inter &= s
                candidates = list(inter)

            out: List[str] = []
            for eid in candidates:
                ts = self._timestamps[eid]
                if from_ns is not None and ts < from_ns:
                    continue
                if to_ns is not None and ts > to_ns:
                    continue
                out.append(eid)
            return sorted(out, key=lambda e: self._timestamps[e])


@dataclass(frozen=True)
class DecodedAuditView:
    event: AuditEvent
    pii_decrypted: Optional[Dict[str, Any]]
    pii_shredded: bool


@dataclass(frozen=True)
class AuditorExportItem:
    event: AuditEvent
    proof: MerkleProof
    segment: SealedSegment


@dataclass(frozen=True)
class AuditorExportBundle:
    bundle_id: str
    generated_at_ns: int
    items: Tuple[AuditorExportItem, ...]


# ---------------------------------------------------------------------------
# Financial Audit Trail Engine
# ---------------------------------------------------------------------------

class _PartitionState:
    def __init__(self, partition_id: str) -> None:
        self.partition_id = partition_id
        self.lock = threading.Lock()
        self.seq_no = 0
        self.last_hash = "0" * 64  # Genesis prev_hash
        self.last_sealed_hash = "0" * 64
        self.buffer: List[AuditEvent] = []
        self.sealed_segment_ids: List[str] = []


class FinancialAuditTrail:
    """
    Partitioned, tamper-evident, WORM-backed Financial Audit Trail supporting:
    - SOX 7-year retention + external trust anchoring
    - PCI-DSS ingress PAN masking & secret redaction
    - GDPR PII crypto-shredding with zero hash-chain breakage
    - O(log N) Merkle inclusion proofs & verifiable offline auditor exports
    """

    GENESIS_HASH = "0" * 64

    def __init__(
        self,
        num_partitions: int = 8,
        segment_max_events: int = 100,
        retention_years: int = 7,
    ) -> None:
        if num_partitions < 1 or segment_max_events < 1:
            raise ValueError("num_partitions and segment_max_events must be >= 1")
        self._num_partitions = num_partitions
        self._segment_max_events = segment_max_events
        self._retention_ns = retention_years * 365 * 86_400 * 1_000_000_000

        self.key_vault = KeyVault()
        self.worm_store = WORMStorage()
        self.trust_anchor = ExternalTrustAnchor()
        self.query_index = AuditQueryIndex()

        self._partitions: Dict[str, _PartitionState] = {
            f"part_{i:02d}": _PartitionState(f"part_{i:02d}") for i in range(num_partitions)
        }

    def _route_partition(self, routing_key: str) -> _PartitionState:
        digest = hashlib.blake2b(routing_key.encode("utf-8"), digest_size=8).digest()
        idx = int.from_bytes(digest, "big") % self._num_partitions
        return self._partitions[f"part_{idx:02d}"]

    def append_event(
        self,
        actor_id: str,
        actor_role: str,
        action: str,
        resource_type: str,
        resource_id: str,
        subject_id: str,
        trace_id: str,
        pii_payload: Optional[Dict[str, Any]] = None,
        before_state: Optional[Dict[str, Any]] = None,
        after_state: Optional[Dict[str, Any]] = None,
        amount_minor: Optional[int] = None,
        currency: Optional[str] = None,
    ) -> AuditEvent:
        if amount_minor is not None:
            if isinstance(amount_minor, bool) or not isinstance(amount_minor, int):
                raise InvalidAmountError("amount_minor must be integer minor units")

        clean_before = PCIDSSSanitizer.sanitize_dict(before_state or {})
        clean_after = PCIDSSSanitizer.sanitize_dict(after_state or {})
        key_id, encrypted_pii_b64 = self.key_vault.encrypt_pii(subject_id, pii_payload or {})

        part = self._route_partition(resource_id)
        with part.lock:
            part.seq_no += 1
            seq_no = part.seq_no
            now_ns = time.time_ns()
            ev_id = f"aud_{uuid.uuid4().hex[:16]}"
            prev_hash = part.last_hash

            draft = AuditEvent(
                event_id=ev_id,
                partition_id=part.partition_id,
                seq_no=seq_no,
                timestamp_ns=now_ns,
                actor_id=actor_id,
                actor_role=actor_role,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                subject_id=subject_id,
                amount_minor=amount_minor,
                currency=currency,
                trace_id=trace_id,
                before_state=clean_before,
                after_state=clean_after,
                pii_key_id=key_id,
                encrypted_pii_b64=encrypted_pii_b64,
                prev_hash=prev_hash,
                event_hash="",
            )
            ev_hash = draft.compute_expected_hash()
            final_ev = AuditEvent(
                event_id=draft.event_id,
                partition_id=draft.partition_id,
                seq_no=draft.seq_no,
                timestamp_ns=draft.timestamp_ns,
                actor_id=draft.actor_id,
                actor_role=draft.actor_role,
                action=draft.action,
                resource_type=draft.resource_type,
                resource_id=draft.resource_id,
                subject_id=draft.subject_id,
                amount_minor=draft.amount_minor,
                currency=draft.currency,
                trace_id=draft.trace_id,
                before_state=draft.before_state,
                after_state=draft.after_state,
                pii_key_id=draft.pii_key_id,
                encrypted_pii_b64=draft.encrypted_pii_b64,
                prev_hash=draft.prev_hash,
                event_hash=ev_hash,
            )

            part.last_hash = ev_hash
            buf_idx = len(part.buffer)
            part.buffer.append(final_ev)
            self.query_index.index_buffered_event(final_ev, buf_idx)

            if len(part.buffer) >= self._segment_max_events:
                self._seal_locked(part)

            return final_ev

    def seal_all_partitions(self) -> List[SealedSegment]:
        sealed: List[SealedSegment] = []
        for part in self._partitions.values():
            with part.lock:
                if part.buffer:
                    sealed.append(self._seal_locked(part))
        return sealed

    def _seal_locked(self, part: _PartitionState) -> SealedSegment:
        events = tuple(part.buffer)
        tree = MerkleTree([ev.event_hash for ev in events])
        start_seq = events[0].seq_no
        end_seq = events[-1].seq_no
        seg_id = f"{part.partition_id}_seg_{start_seq}_{end_seq}_{uuid.uuid4().hex[:8]}"

        anchor = self.trust_anchor.sign_and_anchor(
            segment_id=seg_id,
            partition_id=part.partition_id,
            start_seq=start_seq,
            end_seq=end_seq,
            merkle_root=tree.root_hex,
        )
        now_ns = time.time_ns()
        segment = SealedSegment(
            segment_id=seg_id,
            partition_id=part.partition_id,
            start_seq=start_seq,
            end_seq=end_seq,
            prev_segment_last_hash=part.last_sealed_hash,
            merkle_root=tree.root_hex,
            anchor_signature=anchor.signature_hex,
            retain_until_ns=now_ns + self._retention_ns,
            sealed_at_ns=now_ns,
            events=events,
        )
        self.worm_store.put_worm(segment)
        for idx, ev in enumerate(events):
            self.query_index.promote_to_segment(ev.event_id, seg_id, idx)

        part.last_sealed_hash = events[-1].event_hash
        part.sealed_segment_ids.append(seg_id)
        part.buffer.clear()
        return segment

    def shred_gdpr_subject(self, subject_id: str, actor_id: str, ticket_id: str) -> AuditEvent:
        """
        Executes GDPR Article 17 erasure via crypto-shredding:
        1. Irreversibly destroys subject's DEK in KeyVault.
        2. Appends an immutable GDPR_KEY_SHREDDED compliance record.
        """
        shredded_key_id = self.key_vault.shred_subject_key(subject_id)
        return self.append_event(
            actor_id=actor_id,
            actor_role="PRIVACY_OFFICER",
            action="GDPR_KEY_SHREDDED",
            resource_type="SUBJECT_KEY",
            resource_id=subject_id,
            subject_id="system_privacy",
            trace_id=ticket_id,
            pii_payload={},
            before_state={"key_id": shredded_key_id or "none", "status": "ACTIVE"},
            after_state={"key_id": shredded_key_id or "none", "status": "SHREDDED"},
        )

    def _fetch_event(self, event_id: str) -> AuditEvent:
        part_id, _, seg_id, offset = self.query_index.get_location(event_id)
        if seg_id is not None:
            seg = self.worm_store.get_segment(seg_id)
            return seg.events[offset]
        part = self._partitions[part_id]
        with part.lock:
            # Check if sealed concurrently while looking up
            _, _, seg_id2, offset2 = self.query_index.get_location(event_id)
            if seg_id2 is not None:
                return self.worm_store.get_segment(seg_id2).events[offset2]
            return part.buffer[offset]

    def query_events(
        self,
        actor_id: Optional[str] = None,
        resource_id: Optional[str] = None,
        trace_id: Optional[str] = None,
        from_ns: Optional[int] = None,
        to_ns: Optional[int] = None,
    ) -> List[DecodedAuditView]:
        ids = self.query_index.search_ids(
            actor_id=actor_id,
            resource_id=resource_id,
            trace_id=trace_id,
            from_ns=from_ns,
            to_ns=to_ns,
        )
        views: List[DecodedAuditView] = []
        for eid in ids:
            ev = self._fetch_event(eid)
            decrypted = self.key_vault.decrypt_pii(ev.subject_id, ev.pii_key_id, ev.encrypted_pii_b64)
            views.append(
                DecodedAuditView(
                    event=ev,
                    pii_decrypted=decrypted,
                    pii_shredded=(decrypted is None),
                )
            )
        return views

    def get_merkle_proof(self, event_id: str) -> MerkleProof:
        _, _, seg_id, offset = self.query_index.get_location(event_id)
        if seg_id is None:
            # Seal partition first if still in active buffer
            part_id, _, _, _ = self.query_index.get_location(event_id)
            part = self._partitions[part_id]
            with part.lock:
                if part.buffer:
                    self._seal_locked(part)
            _, _, seg_id, offset = self.query_index.get_location(event_id)
        assert seg_id is not None
        seg = self.worm_store.get_segment(seg_id)
        tree = MerkleTree([e.event_hash for e in seg.events])
        steps = tree.get_proof(offset)
        return MerkleProof(
            event_id=event_id,
            segment_id=seg_id,
            leaf_index=offset,
            event_hash_hex=seg.events[offset].event_hash,
            steps=steps,
            merkle_root_hex=seg.merkle_root,
        )

    def verify_partition_integrity(self, partition_id: str) -> int:
        """
        Verifies entire partition continuity across all sealed WORM segments + active buffer:
        - Gapless seq_no (1..N)
        - Cross-segment prev_hash continuity
        - Recomputed SHA-256 event_hash match
        - Segment Merkle root & External Trust Anchor signature match
        Returns total verified events count.
        """
        part = self._partitions[partition_id]
        with part.lock:
            seg_ids = list(part.sealed_segment_ids)
            buf = list(part.buffer)

        expected_seq = 1
        expected_prev_hash = self.GENESIS_HASH
        verified_count = 0

        for seg_id in seg_ids:
            seg = self.worm_store.get_segment(seg_id)
            if seg.prev_segment_last_hash != expected_prev_hash:
                raise TamperDetectedError(f"Cross-segment link broken at {seg_id}")
            for ev in seg.events:
                if ev.seq_no != expected_seq:
                    raise TamperDetectedError(f"Sequence gap in {seg_id}: expected {expected_seq}, got {ev.seq_no}")
                if ev.prev_hash != expected_prev_hash:
                    raise TamperDetectedError(f"Hash chain broken at seq {ev.seq_no} in {seg_id}")
                if ev.compute_expected_hash() != ev.event_hash:
                    raise TamperDetectedError(f"Event payload tampered at {ev.event_id}")
                expected_prev_hash = ev.event_hash
                expected_seq += 1
                verified_count += 1

            tree = MerkleTree([e.event_hash for e in seg.events])
            if tree.root_hex != seg.merkle_root:
                raise TamperDetectedError(f"Merkle root mismatch in {seg_id}")
            if not self.trust_anchor.verify_anchor(seg):
                raise TamperDetectedError(f"External anchor signature mismatch in {seg_id}")

        for ev in buf:
            if ev.seq_no != expected_seq:
                raise TamperDetectedError(f"Buffer sequence gap: expected {expected_seq}, got {ev.seq_no}")
            if ev.prev_hash != expected_prev_hash:
                raise TamperDetectedError(f"Buffer hash chain broken at {ev.event_id}")
            if ev.compute_expected_hash() != ev.event_hash:
                raise TamperDetectedError(f"Buffer event tampered at {ev.event_id}")
            expected_prev_hash = ev.event_hash
            expected_seq += 1
            verified_count += 1

        return verified_count

    def export_auditor_bundle(self, event_ids: Sequence[str]) -> AuditorExportBundle:
        self.seal_all_partitions()
        items: List[AuditorExportItem] = []
        for eid in event_ids:
            proof = self.get_merkle_proof(eid)
            seg = self.worm_store.get_segment(proof.segment_id)
            ev = seg.events[proof.leaf_index]
            items.append(AuditorExportItem(event=ev, proof=proof, segment=seg))
        return AuditorExportBundle(
            bundle_id=f"bnd_{uuid.uuid4().hex[:12]}",
            generated_at_ns=time.time_ns(),
            items=tuple(items),
        )

    def verify_auditor_bundle(self, bundle: AuditorExportBundle) -> bool:
        """Offline-style verification of every event hash, Merkle inclusion proof, and external anchor."""
        for item in bundle.items:
            if item.event.compute_expected_hash() != item.event.event_hash:
                raise TamperDetectedError(f"Bundle event tampered: {item.event.event_id}")
            if not MerkleTree.verify_proof(
                item.event.event_hash, item.proof.steps, item.segment.merkle_root
            ):
                raise TamperDetectedError(f"Bundle Merkle proof invalid for {item.event.event_id}")
            if not self.trust_anchor.verify_anchor(item.segment):
                raise TamperDetectedError(f"Bundle segment anchor invalid for {item.segment.segment_id}")
        return True


# ---------------------------------------------------------------------------
# Comprehensive Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    print("Running Financial Audit Trail LLD tests...")
    audit = FinancialAuditTrail(num_partitions=4, segment_max_events=5, retention_years=7)

    # 1. PCI-DSS PAN sanitization & CVV redaction at ingress
    ev_pci = audit.append_event(
        actor_id="svc_checkout",
        actor_role="SERVICE",
        action="CARD_AUTH_ATTEMPT",
        resource_type="PAYMENT",
        resource_id="pay_001",
        subject_id="usr_alice",
        trace_id="tr_pci_1",
        pii_payload={
            "email": "alice@example.com",
            "card_note": "Charged 4111111111111111 via checkout",
            "cvv": "999",
        },
        before_state={"status": "INIT"},
        after_state={"status": "AUTHORIZED", "pan": "4111-1111-1111-1111"},
        amount_minor=12_500,
        currency="USD",
    )
    assert ev_pci.after_state["pan"] == "411111******1111"
    views_pci = audit.query_events(resource_id="pay_001")
    assert len(views_pci) == 1 and not views_pci[0].pii_shredded
    assert views_pci[0].pii_decrypted["cvv"] == "[REDACTED_PCI]"
    assert views_pci[0].pii_decrypted["card_note"] == "Charged 411111******1111 via checkout"
    assert views_pci[0].pii_decrypted["email"] == "alice@example.com"

    # 2. High-concurrency multi-partition append + automatic segment sealing
    def worker(i: int) -> str:
        ev = audit.append_event(
            actor_id=f"usr_{i % 3}",
            actor_role="TRADER",
            action="LEDGER_TRANSFER",
            resource_type="ACCOUNT",
            resource_id=f"acct_{i % 10}",
            subject_id="usr_alice" if i % 2 == 0 else "usr_bob",
            trace_id=f"tr_{i}",
            pii_payload={"email": "alice@example.com" if i % 2 == 0 else "bob@example.com", "ip": "203.0.113.10"},
            before_state={"bal": 1000 + i},
            after_state={"bal": 900 + i},
            amount_minor=100,
            currency="USD",
        )
        return ev.event_id

    with ThreadPoolExecutor(max_workers=8) as pool:
        created_ids = list(pool.map(worker, range(45)))

    audit.seal_all_partitions()

    # Verify all 4 partitions end-to-end (46 total events across sealed WORM segments)
    total_verified = 0
    for pid in [f"part_{i:02d}" for i in range(4)]:
        total_verified += audit.verify_partition_integrity(pid)
    assert total_verified == 46

    # 3. Merkle Inclusion Proof + Auditor Export Bundle verification
    sample_ids = [ev_pci.event_id, created_ids[0], created_ids[22], created_ids[44]]
    bundle = audit.export_auditor_bundle(sample_ids)
    assert audit.verify_auditor_bundle(bundle)
    assert len(bundle.items) == 4

    # 4. GDPR Crypto-Shredding WITHOUT breaking hash chains or Merkle proofs!
    shred_ev = audit.shred_gdpr_subject("usr_alice", actor_id="dpo_jane", ticket_id="gdpr_req_42")
    assert shred_ev.action == "GDPR_KEY_SHREDDED"

    # Alice's PII is now cryptographically unrecoverable, while Bob's PII remains readable!
    alice_views = audit.query_events(resource_id="pay_001")
    assert len(alice_views) == 1
    assert alice_views[0].pii_shredded is True
    assert alice_views[0].pii_decrypted is None
    assert alice_views[0].event.amount_minor == 12_500  # Financial SOX metadata intact!

    bob_views = [v for v in audit.query_events(actor_id="usr_1") if v.event.subject_id == "usr_bob"]
    assert len(bob_views) > 0 and bob_views[0].pii_shredded is False
    assert bob_views[0].pii_decrypted["email"] == "bob@example.com"

    # Re-verify ALL partitions and the prior Auditor Bundle AFTER crypto-shredding!
    audit.seal_all_partitions()
    post_shred_verified = sum(audit.verify_partition_integrity(f"part_{i:02d}") for i in range(4))
    assert post_shred_verified == 47
    assert audit.verify_auditor_bundle(bundle)  # 100% VALID post-shredding!

    # 5. WORM COMPLIANCE Storage enforcement (rejects overwrite and premature deletion)
    seg0 = bundle.items[0].segment
    try:
        audit.worm_store.put_worm(seg0)
        assert False, "WORM overwrite must fail"
    except WORMViolationError:
        pass

    try:
        audit.worm_store.delete_segment(seg0.segment_id)
        assert False, "WORM premature delete must fail"
    except WORMViolationError:
        pass

    # Deletion succeeds ONLY after 7-year retention timestamp expires
    audit.worm_store.delete_segment(seg0.segment_id, current_ns=seg0.retain_until_ns + 1)
    # Restore seg0 for tamper-detection test below
    audit.worm_store.put_worm(seg0)

    # 6. Tamper Detection Test: alter 1 cent (`amount_minor`) in a sealed WORM segment!
    victim_ev = seg0.events[0]
    tampered_ev = AuditEvent(
        event_id=victim_ev.event_id,
        partition_id=victim_ev.partition_id,
        seq_no=victim_ev.seq_no,
        timestamp_ns=victim_ev.timestamp_ns,
        actor_id=victim_ev.actor_id,
        actor_role=victim_ev.actor_role,
        action=victim_ev.action,
        resource_type=victim_ev.resource_type,
        resource_id=victim_ev.resource_id,
        subject_id=victim_ev.subject_id,
        amount_minor=(victim_ev.amount_minor or 0) + 1,  # Tampered by 1 cent!
        currency=victim_ev.currency,
        trace_id=victim_ev.trace_id,
        before_state=victim_ev.before_state,
        after_state=victim_ev.after_state,
        pii_key_id=victim_ev.pii_key_id,
        encrypted_pii_b64=victim_ev.encrypted_pii_b64,
        prev_hash=victim_ev.prev_hash,
        event_hash=victim_ev.event_hash,
    )
    tampered_seg = SealedSegment(
        segment_id=seg0.segment_id,
        partition_id=seg0.partition_id,
        start_seq=seg0.start_seq,
        end_seq=seg0.end_seq,
        prev_segment_last_hash=seg0.prev_segment_last_hash,
        merkle_root=seg0.merkle_root,
        anchor_signature=seg0.anchor_signature,
        retain_until_ns=seg0.retain_until_ns,
        sealed_at_ns=seg0.sealed_at_ns,
        events=(tampered_ev,) + seg0.events[1:],
    )
    audit.worm_store.tamper_segment_for_test(tampered_seg)

    try:
        audit.verify_partition_integrity(seg0.partition_id)
        assert False, "1-cent tampering MUST be detected!"
    except TamperDetectedError:
        pass

    print(
        f"All Financial Audit Trail LLD tests passed! "
        f"(verified_events={post_shred_verified}, bundle_proofs={len(bundle.items)}, "
        f"gdpr_shred_preserved_chain=True, 1c_tamper_caught=True)"
    )


if __name__ == "__main__":
    run_tests()
