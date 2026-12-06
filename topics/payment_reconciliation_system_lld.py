"""
Payment Reconciliation System (3-Way Matching & Break Resolution) - LLD Reference
================================================================================
Python 3 Standard Library Only.

Key Architectural & Financial Invariants Implemented:
1. Canonical Minor-Unit Integer Records across 3 sources: LEDGER, PSP, BANK.
2. Multi-Layer Ingestion Deduplication:
   - File-level SHA-256 checksum dedup
   - Control-total completeness verification (count & sum)
   - Record-level (source, external_tx_id, tx_type) dedup + amended restatement handling
3. Multi-Pass 3-Way Matching Funnel:
   - Pass 1: Exact 3-way match (LEDGER <-> PSP <-> BANK)
   - Pass 2: Many-to-One Batch Net Settlement (N LEDGER + N PSP <-> 1 BANK payout line)
   - Pass 3: Tolerance & Time-Window Fuzzy Match (minor-unit/bps tolerance + ambiguity guard)
   - Pass 4: 2-Way Partial Match (LEDGER <-> PSP matched, BANK pending carry-forward)
4. Discrepancy / Break Classification & Carry-Forward Aging:
   - TIMING_DIFFERENCE (INFO, carried forward) -> upgrades to MISSING_IN_BANK (P1) past SLA
   - AMOUNT_MISMATCH, STATUS_MISMATCH, MISSING_IN_LEDGER (P0), MISSING_IN_PSP, DUPLICATE_SETTLEMENT
5. Idempotent Replay & Auto-Adjustment:
   - Deterministic break_id = sha256(break_type + sorted record_ids)
   - Replaying after late/restated bank files resolves prior breaks without duplicating breaks
     or double-posting idempotent ledger adjustments.
"""

from __future__ import annotations

import hashlib
import json
import threading
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# Domain Exceptions & Enums
# ---------------------------------------------------------------------------

class ReconError(Exception):
    """Base exception for reconciliation errors."""


class ControlTotalMismatchError(ReconError):
    """Raised when an ingested batch fails file-level completeness checks."""


class InvalidAmountError(ReconError):
    """Raised when a non-integer or boolean amount is supplied."""


class SourceType(str, Enum):
    LEDGER = "LEDGER"
    PSP = "PSP"
    BANK = "BANK"


class TxType(str, Enum):
    CAPTURE = "CAPTURE"
    REFUND = "REFUND"
    CHARGEBACK = "CHARGEBACK"
    FEE = "FEE"
    PAYOUT = "PAYOUT"


class ReconMode(str, Enum):
    STREAMING_2WAY = "STREAMING_2WAY"
    BATCH_3WAY = "BATCH_3WAY"
    REPLAY = "REPLAY"


class BreakType(str, Enum):
    TIMING_DIFFERENCE = "TIMING_DIFFERENCE"
    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    MISSING_IN_LEDGER = "MISSING_IN_LEDGER"
    MISSING_IN_PSP = "MISSING_IN_PSP"
    MISSING_IN_BANK = "MISSING_IN_BANK"
    STATUS_MISMATCH = "STATUS_MISMATCH"
    DUPLICATE_SETTLEMENT = "DUPLICATE_SETTLEMENT"
    AMBIGUOUS_MATCH = "AMBIGUOUS_MATCH"


class Severity(str, Enum):
    INFO = "INFO"
    P2 = "P2"
    P1 = "P1"
    P0 = "P0"


class BreakStatus(str, Enum):
    OPEN = "OPEN"
    AUTO_RESOLVED = "AUTO_RESOLVED"
    ESCALATED = "ESCALATED"
    RESOLVED_MANUAL = "RESOLVED_MANUAL"
    SUPERSEDED = "SUPERSEDED"


def _require_int_minor(val: int, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise InvalidAmountError(f"{label} must be integer minor units, got {type(val).__name__}")
    return val


# ---------------------------------------------------------------------------
# Canonical Models
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class NormalizedRecord:
    record_id: str
    source: SourceType
    external_tx_id: str
    tx_type: TxType
    gross_minor: int
    fee_minor: int
    net_minor: int
    currency: str
    timestamp_s: int
    payout_batch_id: Optional[str] = None
    merchant_id: Optional[str] = None
    correlation_ref: Optional[str] = None
    superseded: bool = False

    def __post_init__(self) -> None:
        _require_int_minor(self.gross_minor, "gross_minor")
        _require_int_minor(self.fee_minor, "fee_minor")
        _require_int_minor(self.net_minor, "net_minor")
        if len(self.currency) != 3 or not self.currency.isupper():
            raise ReconError(f"Invalid currency {self.currency!r}")

    @property
    def payload_hash(self) -> str:
        canonical = {
            "source": self.source.value,
            "external_tx_id": self.external_tx_id,
            "tx_type": self.tx_type.value,
            "gross_minor": self.gross_minor,
            "fee_minor": self.fee_minor,
            "net_minor": self.net_minor,
            "currency": self.currency,
            "payout_batch_id": self.payout_batch_id,
            "merchant_id": self.merchant_id,
        }
        raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class ReconConfig:
    abs_tolerance_minor: int = 2         # e.g. +-2 cents rounding
    bps_tolerance: int = 5               # e.g. 5 bps (0.05%) FX slippage
    time_window_s: int = 3 * 86_400      # 3 days matching window
    settlement_sla_s: int = 3 * 86_400   # Escalate TIMING_DIFFERENCE past 3 days
    auto_adjust_fee_limit_minor: int = 500  # Auto-adjust bank fees <= $5.00

    def allowed_diff(self, amount_minor: int) -> int:
        bps_amt = (abs(amount_minor) * self.bps_tolerance + 5_000) // 10_000
        return max(self.abs_tolerance_minor, bps_amt)


@dataclass(frozen=True)
class MatchGroup:
    match_id: str
    rule_name: str
    currency: str
    record_ids: Tuple[str, ...]
    discrepancy_minor: int
    created_at_s: int


@dataclass
class ReconBreak:
    break_id: str
    break_type: BreakType
    severity: Severity
    currency: str
    discrepancy_minor: int
    record_ids: Tuple[str, ...]
    first_seen_s: int
    last_seen_s: int
    age_days: int
    status: BreakStatus
    last_run_id: str
    details: str = ""
    adjustment_idempotency_key: Optional[str] = None
    resolution_note: Optional[str] = None


@dataclass(frozen=True)
class IngestResult:
    file_checksum: str
    duplicate_file: bool
    accepted_count: int
    dedup_skipped_count: int
    superseded_count: int
    duplicate_settlement_records: Tuple[NormalizedRecord, ...]


@dataclass(frozen=True)
class ReconReport:
    run_id: str
    mode: ReconMode
    total_evaluated: int
    matched_groups: int
    matched_records: int
    open_timing_count: int
    open_breaks_count: int
    auto_resolved_count: int
    breaks_by_type: Dict[BreakType, int]
    auto_adjustments_posted: int


# ---------------------------------------------------------------------------
# Ingestion & Multi-Layer Deduplication
# ---------------------------------------------------------------------------

class IngestionDeduplicator:
    """
    Handles batch/stream ingestion with:
    1. File-level SHA-256 deduplication
    2. Control-total validation (expected_count, expected_net_sum)
    3. Record-level (source, external_tx_id, tx_type) deduplication
       - Identical payload_hash -> idempotent skip
       - Changed payload_hash -> supersede previous record (amendment)
       - Explicit duplicate bank/PSP settlement detection when distinct settlement IDs carry same correlation_ref
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._seen_files: Set[str] = set()
        # (source, external_tx_id, tx_type) -> NormalizedRecord
        self._active_by_key: Dict[Tuple[SourceType, str, TxType], NormalizedRecord] = {}
        self._all_records_by_id: Dict[str, NormalizedRecord] = {}
        # Detect duplicate settlements by (source, correlation_ref) when correlation_ref is set
        self._settlement_by_corr: Dict[Tuple[SourceType, str], List[str]] = {}

    def ingest_batch(
        self,
        raw_payload_bytes: bytes,
        records: Sequence[NormalizedRecord],
        expected_count: Optional[int] = None,
        expected_net_sum: Optional[int] = None,
    ) -> IngestResult:
        checksum = hashlib.sha256(raw_payload_bytes).hexdigest()

        # Validate control totals before mutating state
        if expected_count is not None and len(records) != expected_count:
            raise ControlTotalMismatchError(
                f"Control count mismatch: expected {expected_count}, got {len(records)}"
            )
        if expected_net_sum is not None:
            actual_sum = sum(r.net_minor for r in records)
            if actual_sum != expected_net_sum:
                raise ControlTotalMismatchError(
                    f"Control net sum mismatch: expected {expected_net_sum}, got {actual_sum}"
                )

        with self._lock:
            if checksum in self._seen_files:
                return IngestResult(
                    file_checksum=checksum,
                    duplicate_file=True,
                    accepted_count=0,
                    dedup_skipped_count=len(records),
                    superseded_count=0,
                    duplicate_settlement_records=(),
                )

            accepted = 0
            skipped = 0
            superseded = 0
            dup_settlements: List[NormalizedRecord] = []

            for rec in records:
                key = (rec.source, rec.external_tx_id, rec.tx_type)
                existing = self._active_by_key.get(key)
                if existing is not None:
                    if existing.payload_hash == rec.payload_hash:
                        skipped += 1
                        continue
                    # Amended / restated record: supersede old record rather than mutating
                    old_sup = NormalizedRecord(
                        record_id=existing.record_id,
                        source=existing.source,
                        external_tx_id=existing.external_tx_id,
                        tx_type=existing.tx_type,
                        gross_minor=existing.gross_minor,
                        fee_minor=existing.fee_minor,
                        net_minor=existing.net_minor,
                        currency=existing.currency,
                        timestamp_s=existing.timestamp_s,
                        payout_batch_id=existing.payout_batch_id,
                        merchant_id=existing.merchant_id,
                        correlation_ref=existing.correlation_ref,
                        superseded=True,
                    )
                    self._all_records_by_id[existing.record_id] = old_sup
                    superseded += 1

                self._active_by_key[key] = rec
                self._all_records_by_id[rec.record_id] = rec
                accepted += 1

                if rec.correlation_ref:
                    ckey = (rec.source, rec.correlation_ref)
                    seen_ids = self._settlement_by_corr.setdefault(ckey, [])
                    if rec.record_id not in seen_ids:
                        seen_ids.append(rec.record_id)
                    if len(seen_ids) > 1:
                        dup_settlements.append(rec)

            self._seen_files.add(checksum)
            return IngestResult(
                file_checksum=checksum,
                duplicate_file=False,
                accepted_count=accepted,
                dedup_skipped_count=skipped,
                superseded_count=superseded,
                duplicate_settlement_records=tuple(dup_settlements),
            )

    def get_active_records(
        self,
        window_start_s: Optional[int] = None,
        window_end_s: Optional[int] = None,
    ) -> List[NormalizedRecord]:
        with self._lock:
            out: List[NormalizedRecord] = []
            for rec in self._active_by_key.values():
                if rec.superseded:
                    continue
                if window_start_s is not None and rec.timestamp_s < window_start_s:
                    continue
                if window_end_s is not None and rec.timestamp_s > window_end_s:
                    continue
                out.append(rec)
            return out

    def get_record(self, record_id: str) -> NormalizedRecord:
        with self._lock:
            return self._all_records_by_id[record_id]


# ---------------------------------------------------------------------------
# Multi-Pass Matching Strategies
# ---------------------------------------------------------------------------

@dataclass
class MatchPassResult:
    groups: List[MatchGroup]
    consumed_ids: Set[str]
    detected_breaks: List[ReconBreak] = field(default_factory=list)


class MatchingStrategy(ABC):
    @abstractmethod
    def match(
        self,
        pool: Sequence[NormalizedRecord],
        config: ReconConfig,
        now_s: int,
        run_id: str,
        mode: ReconMode,
    ) -> MatchPassResult:
        ...


def _deterministic_break_id(break_type: BreakType, record_ids: Sequence[str]) -> str:
    joined = f"{break_type.value}|" + ",".join(sorted(record_ids))
    return "brk_" + hashlib.sha256(joined.encode("utf-8")).hexdigest()[:20]


class ExactThreeWayPass(MatchingStrategy):
    """Pass 1: Exact 1:1:1 match across LEDGER, PSP, and BANK on (currency, external_tx_id)."""

    def match(
        self,
        pool: Sequence[NormalizedRecord],
        config: ReconConfig,
        now_s: int,
        run_id: str,
        mode: ReconMode,
    ) -> MatchPassResult:
        if mode == ReconMode.STREAMING_2WAY:
            return MatchPassResult(groups=[], consumed_ids=set())

        by_key: Dict[Tuple[str, str], Dict[SourceType, List[NormalizedRecord]]] = {}
        for rec in pool:
            key = (rec.currency, rec.correlation_ref or rec.external_tx_id)
            by_key.setdefault(key, {}).setdefault(rec.source, []).append(rec)

        groups: List[MatchGroup] = []
        consumed: Set[str] = set()
        breaks: List[ReconBreak] = []

        for (currency, _), src_map in by_key.items():
            ledgers = src_map.get(SourceType.LEDGER, [])
            psps = src_map.get(SourceType.PSP, [])
            banks = src_map.get(SourceType.BANK, [])
            if len(ledgers) == 1 and len(psps) == 1 and len(banks) == 1:
                l_rec, p_rec, b_rec = ledgers[0], psps[0], banks[0]
                if l_rec.tx_type != p_rec.tx_type:
                    brk_ids = tuple(sorted([l_rec.record_id, p_rec.record_id, b_rec.record_id]))
                    breaks.append(
                        ReconBreak(
                            break_id=_deterministic_break_id(BreakType.STATUS_MISMATCH, brk_ids),
                            break_type=BreakType.STATUS_MISMATCH,
                            severity=Severity.P0,
                            currency=currency,
                            discrepancy_minor=abs(l_rec.net_minor - p_rec.net_minor),
                            record_ids=brk_ids,
                            first_seen_s=now_s,
                            last_seen_s=now_s,
                            age_days=0,
                            status=BreakStatus.OPEN,
                            last_run_id=run_id,
                            details=f"TxType mismatch: Ledger={l_rec.tx_type.value}, PSP={p_rec.tx_type.value}",
                        )
                    )
                    consumed.update(brk_ids)
                    continue

                if (
                    l_rec.net_minor == p_rec.net_minor == b_rec.net_minor
                    and abs(b_rec.timestamp_s - l_rec.timestamp_s) <= config.time_window_s
                ):
                    rids = tuple(sorted([l_rec.record_id, p_rec.record_id, b_rec.record_id]))
                    groups.append(
                        MatchGroup(
                            match_id="mg_" + hashlib.sha256(",".join(rids).encode()).hexdigest()[:16],
                            rule_name="EXACT_3WAY",
                            currency=currency,
                            record_ids=rids,
                            discrepancy_minor=0,
                            created_at_s=now_s,
                        )
                    )
                    consumed.update(rids)

        return MatchPassResult(groups=groups, consumed_ids=consumed, detected_breaks=breaks)


class BatchNetSettlementPass(MatchingStrategy):
    """
    Pass 2: Many-to-One Batch Net Settlement Match.
    Groups N PSP records (e.g. captures + refunds) sharing `payout_batch_id` along with their
    matching Ledger records, and matches the net aggregate against 1 Bank PAYOUT wire.
    """

    def match(
        self,
        pool: Sequence[NormalizedRecord],
        config: ReconConfig,
        now_s: int,
        run_id: str,
        mode: ReconMode,
    ) -> MatchPassResult:
        if mode == ReconMode.STREAMING_2WAY:
            return MatchPassResult(groups=[], consumed_ids=set())

        psp_by_batch: Dict[Tuple[str, str], List[NormalizedRecord]] = {}
        bank_by_batch: Dict[Tuple[str, str], List[NormalizedRecord]] = {}
        ledger_by_tx: Dict[Tuple[str, str, TxType], NormalizedRecord] = {}

        for rec in pool:
            if rec.source == SourceType.PSP and rec.payout_batch_id:
                psp_by_batch.setdefault((rec.currency, rec.payout_batch_id), []).append(rec)
            elif rec.source == SourceType.BANK and rec.tx_type == TxType.PAYOUT and rec.payout_batch_id:
                bank_by_batch.setdefault((rec.currency, rec.payout_batch_id), []).append(rec)
            elif rec.source == SourceType.LEDGER:
                ledger_by_tx[(rec.currency, rec.external_tx_id, rec.tx_type)] = rec

        groups: List[MatchGroup] = []
        consumed: Set[str] = set()
        breaks: List[ReconBreak] = []

        for (currency, batch_id), bank_lines in bank_by_batch.items():
            if len(bank_lines) != 1:
                continue
            bank_rec = bank_lines[0]
            psp_items = psp_by_batch.get((currency, batch_id), [])
            if not psp_items:
                continue

            # Pair each PSP item with its Ledger item; signed contribution (+CAPTURE, -REFUND/-CHARGEBACK)
            matched_ledgers: List[NormalizedRecord] = []
            all_paired = True
            psp_batch_net = 0
            ledger_batch_net = 0

            for p in psp_items:
                sign = -1 if p.tx_type in (TxType.REFUND, TxType.CHARGEBACK, TxType.FEE) else 1
                psp_batch_net += sign * p.net_minor
                l_rec = ledger_by_tx.get((currency, p.external_tx_id, p.tx_type))
                if l_rec is None:
                    all_paired = False
                else:
                    matched_ledgers.append(l_rec)
                    ledger_batch_net += sign * l_rec.net_minor

            if not all_paired:
                # Some PSP batch items are missing in Ledger -> do not consume; let break classifier catch them
                continue

            diff_bank = abs(psp_batch_net - bank_rec.net_minor)
            diff_ledger = abs(ledger_batch_net - psp_batch_net)
            tol = config.allowed_diff(bank_rec.net_minor)

            if diff_bank <= tol and diff_ledger <= tol:
                rids = tuple(
                    sorted([bank_rec.record_id] + [p.record_id for p in psp_items] + [l.record_id for l in matched_ledgers])
                )
                groups.append(
                    MatchGroup(
                        match_id="mg_" + hashlib.sha256(",".join(rids).encode()).hexdigest()[:16],
                        rule_name="BATCH_3WAY_NET",
                        currency=currency,
                        record_ids=rids,
                        discrepancy_minor=max(diff_bank, diff_ledger),
                        created_at_s=now_s,
                    )
                )
                consumed.update(rids)
            else:
                rids = tuple(
                    sorted([bank_rec.record_id] + [p.record_id for p in psp_items] + [l.record_id for l in matched_ledgers])
                )
                breaks.append(
                    ReconBreak(
                        break_id=_deterministic_break_id(BreakType.AMOUNT_MISMATCH, rids),
                        break_type=BreakType.AMOUNT_MISMATCH,
                        severity=Severity.P1,
                        currency=currency,
                        discrepancy_minor=max(diff_bank, diff_ledger),
                        record_ids=rids,
                        first_seen_s=now_s,
                        last_seen_s=now_s,
                        age_days=0,
                        status=BreakStatus.OPEN,
                        last_run_id=run_id,
                        details=(
                            f"Batch {batch_id} mismatch: ledger_net={ledger_batch_net}, "
                            f"psp_net={psp_batch_net}, bank_net={bank_rec.net_minor}"
                        ),
                    )
                )
                consumed.update(rids)

        return MatchPassResult(groups=groups, consumed_ids=consumed, detected_breaks=breaks)


class ToleranceWindowPass(MatchingStrategy):
    """
    Pass 3: 3-way or 2-way key match within configurable amount tolerance and time window.
    Also handles fuzzy (currency, merchant_id, tx_type) matching when external_tx_id was truncated
    on Bank side, enforcing strict uniqueness (ambiguity > 1 raises AMBIGUOUS_MATCH).
    """

    def match(
        self,
        pool: Sequence[NormalizedRecord],
        config: ReconConfig,
        now_s: int,
        run_id: str,
        mode: ReconMode,
    ) -> MatchPassResult:
        groups: List[MatchGroup] = []
        consumed: Set[str] = set()
        breaks: List[ReconBreak] = []

        # Sub-pass 3A: Same external_tx_id across 3 sources with minor-unit / FX tolerance
        by_tx: Dict[Tuple[str, str, TxType], Dict[SourceType, NormalizedRecord]] = {}
        for rec in pool:
            by_tx.setdefault((rec.currency, rec.external_tx_id, rec.tx_type), {})[rec.source] = rec

        for (currency, _, _), src_map in by_tx.items():
            if (
                mode == ReconMode.BATCH_3WAY
                and SourceType.LEDGER in src_map
                and SourceType.PSP in src_map
                and SourceType.BANK in src_map
            ):
                l_rec, p_rec, b_rec = src_map[SourceType.LEDGER], src_map[SourceType.PSP], src_map[SourceType.BANK]
                tol = config.allowed_diff(l_rec.net_minor)
                max_diff = max(abs(l_rec.net_minor - p_rec.net_minor), abs(p_rec.net_minor - b_rec.net_minor))
                time_ok = abs(b_rec.timestamp_s - l_rec.timestamp_s) <= config.time_window_s
                rids = tuple(sorted([l_rec.record_id, p_rec.record_id, b_rec.record_id]))

                if max_diff <= tol and time_ok:
                    groups.append(
                        MatchGroup(
                            match_id="mg_" + hashlib.sha256(",".join(rids).encode()).hexdigest()[:16],
                            rule_name="TOLERANCE_3WAY",
                            currency=currency,
                            record_ids=rids,
                            discrepancy_minor=max_diff,
                            created_at_s=now_s,
                        )
                    )
                    consumed.update(rids)
                elif max_diff > tol:
                    breaks.append(
                        ReconBreak(
                            break_id=_deterministic_break_id(BreakType.AMOUNT_MISMATCH, rids),
                            break_type=BreakType.AMOUNT_MISMATCH,
                            severity=Severity.P1,
                            currency=currency,
                            discrepancy_minor=max_diff,
                            record_ids=rids,
                            first_seen_s=now_s,
                            last_seen_s=now_s,
                            age_days=0,
                            status=BreakStatus.OPEN,
                            last_run_id=run_id,
                            details=f"3-way amount divergence={max_diff} (tol={tol})",
                        )
                    )
                    consumed.update(rids)

        # Sub-pass 3B: Fuzzy fallback when Bank omits external_tx_id (match on currency+merchant+type+tol+window)
        if mode != ReconMode.STREAMING_2WAY:
            rem_banks = [r for r in pool if r.record_id not in consumed and r.source == SourceType.BANK and not r.payout_batch_id]
            rem_ledgers = [r for r in pool if r.record_id not in consumed and r.source == SourceType.LEDGER]
            rem_psps = [r for r in pool if r.record_id not in consumed and r.source == SourceType.PSP]

            psp_by_tx = {(p.currency, p.external_tx_id, p.tx_type): p for p in rem_psps}
            for b_rec in rem_banks:
                if not b_rec.merchant_id:
                    continue
                candidates: List[Tuple[NormalizedRecord, NormalizedRecord]] = []
                for l_rec in rem_ledgers:
                    if l_rec.record_id in consumed:
                        continue
                    if (l_rec.currency, l_rec.merchant_id, l_rec.tx_type) != (b_rec.currency, b_rec.merchant_id, b_rec.tx_type):
                        continue
                    if abs(b_rec.timestamp_s - l_rec.timestamp_s) > config.time_window_s:
                        continue
                    tol = config.allowed_diff(l_rec.net_minor)
                    if abs(b_rec.net_minor - l_rec.net_minor) <= tol:
                        p_rec = psp_by_tx.get((l_rec.currency, l_rec.external_tx_id, l_rec.tx_type))
                        if p_rec is not None and p_rec.record_id not in consumed:
                            candidates.append((l_rec, p_rec))

                if len(candidates) == 1:
                    l_rec, p_rec = candidates[0]
                    rids = tuple(sorted([l_rec.record_id, p_rec.record_id, b_rec.record_id]))
                    groups.append(
                        MatchGroup(
                            match_id="mg_" + hashlib.sha256(",".join(rids).encode()).hexdigest()[:16],
                            rule_name="FUZZY_MERCHANT_WINDOW_3WAY",
                            currency=b_rec.currency,
                            record_ids=rids,
                            discrepancy_minor=abs(b_rec.net_minor - l_rec.net_minor),
                            created_at_s=now_s,
                        )
                    )
                    consumed.update(rids)
                elif len(candidates) > 1:
                    rids = tuple(sorted([b_rec.record_id] + [c[0].record_id for c in candidates]))
                    breaks.append(
                        ReconBreak(
                            break_id=_deterministic_break_id(BreakType.AMBIGUOUS_MATCH, rids),
                            break_type=BreakType.AMBIGUOUS_MATCH,
                            severity=Severity.P2,
                            currency=b_rec.currency,
                            discrepancy_minor=0,
                            record_ids=rids,
                            first_seen_s=now_s,
                            last_seen_s=now_s,
                            age_days=0,
                            status=BreakStatus.OPEN,
                            last_run_id=run_id,
                            details=f"Bank record {b_rec.record_id} ambiguously matched {len(candidates)} candidates",
                        )
                    )
                    consumed.add(b_rec.record_id)

        return MatchPassResult(groups=groups, consumed_ids=consumed, detected_breaks=breaks)


class TwoWayPendingPass(MatchingStrategy):
    """
    Pass 4: Matches Ledger <-> PSP when Bank settlement hasn't arrived yet.
    - In STREAMING_2WAY mode: emits a matched 2-way group (zero false alarms).
    - In BATCH_3WAY mode: classifies as TIMING_DIFFERENCE (INFO) within SLA, or MISSING_IN_BANK (P1) past SLA.
    """

    def match(
        self,
        pool: Sequence[NormalizedRecord],
        config: ReconConfig,
        now_s: int,
        run_id: str,
        mode: ReconMode,
    ) -> MatchPassResult:
        by_key: Dict[Tuple[str, str, TxType], Dict[SourceType, NormalizedRecord]] = {}
        for rec in pool:
            if rec.source in (SourceType.LEDGER, SourceType.PSP):
                by_key.setdefault((rec.currency, rec.external_tx_id, rec.tx_type), {})[rec.source] = rec

        groups: List[MatchGroup] = []
        consumed: Set[str] = set()
        breaks: List[ReconBreak] = []

        for (currency, _, _), src_map in by_key.items():
            l_rec = src_map.get(SourceType.LEDGER)
            p_rec = src_map.get(SourceType.PSP)
            if l_rec is None or p_rec is None:
                continue

            tol = config.allowed_diff(l_rec.net_minor)
            diff = abs(l_rec.net_minor - p_rec.net_minor)
            rids = tuple(sorted([l_rec.record_id, p_rec.record_id]))

            if diff > tol:
                breaks.append(
                    ReconBreak(
                        break_id=_deterministic_break_id(BreakType.AMOUNT_MISMATCH, rids),
                        break_type=BreakType.AMOUNT_MISMATCH,
                        severity=Severity.P1,
                        currency=currency,
                        discrepancy_minor=diff,
                        record_ids=rids,
                        first_seen_s=now_s,
                        last_seen_s=now_s,
                        age_days=0,
                        status=BreakStatus.OPEN,
                        last_run_id=run_id,
                        details=f"Ledger-PSP 2-way mismatch: ledger={l_rec.net_minor}, psp={p_rec.net_minor}",
                    )
                )
                consumed.update(rids)
                continue

            if mode == ReconMode.STREAMING_2WAY:
                groups.append(
                    MatchGroup(
                        match_id="mg_" + hashlib.sha256(",".join(rids).encode()).hexdigest()[:16],
                        rule_name="STREAMING_2WAY",
                        currency=currency,
                        record_ids=rids,
                        discrepancy_minor=diff,
                        created_at_s=now_s,
                    )
                )
                consumed.update(rids)
            else:
                # In 3-way batch mode, bank settlement is missing: check SLA age
                age_s = max(0, now_s - min(l_rec.timestamp_s, p_rec.timestamp_s))
                age_days = age_s // 86_400
                if age_s <= config.settlement_sla_s:
                    breaks.append(
                        ReconBreak(
                            break_id=_deterministic_break_id(BreakType.TIMING_DIFFERENCE, rids),
                            break_type=BreakType.TIMING_DIFFERENCE,
                            severity=Severity.INFO,
                            currency=currency,
                            discrepancy_minor=0,
                            record_ids=rids,
                            first_seen_s=now_s,
                            last_seen_s=now_s,
                            age_days=age_days,
                            status=BreakStatus.OPEN,
                            last_run_id=run_id,
                            details=f"In-transit awaiting bank settlement (age={age_days}d)",
                        )
                    )
                else:
                    breaks.append(
                        ReconBreak(
                            break_id=_deterministic_break_id(BreakType.MISSING_IN_BANK, rids),
                            break_type=BreakType.MISSING_IN_BANK,
                            severity=Severity.P1,
                            currency=currency,
                            discrepancy_minor=l_rec.net_minor,
                            record_ids=rids,
                            first_seen_s=now_s,
                            last_seen_s=now_s,
                            age_days=age_days,
                            status=BreakStatus.ESCALATED,
                            last_run_id=run_id,
                            details=f"Bank settlement missing past SLA ({age_days}d)",
                        )
                    )
                consumed.update(rids)

        return MatchPassResult(groups=groups, consumed_ids=consumed, detected_breaks=breaks)


# ---------------------------------------------------------------------------
# Reconciliation Engine (Carry-Forward, Break Classification & Idempotent Replay)
# ---------------------------------------------------------------------------

class LedgerAdjustmentClient:
    """Mockable idempotent client representing calls to Financial Ledger API."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.posted_adjustments: Dict[str, Dict[str, object]] = {}

    def post_adjustment_idempotent(
        self,
        idempotency_key: str,
        currency: str,
        amount_minor: int,
        reason: str,
    ) -> bool:
        with self._lock:
            if idempotency_key in self.posted_adjustments:
                return False  # Idempotent no-op!
            self.posted_adjustments[idempotency_key] = {
                "currency": currency,
                "amount_minor": amount_minor,
                "reason": reason,
            }
            return True


class ReconciliationEngine:
    def __init__(
        self,
        config: Optional[ReconConfig] = None,
        ledger_client: Optional[LedgerAdjustmentClient] = None,
    ) -> None:
        self._lock = threading.RLock()
        self.config = config or ReconConfig()
        self.deduplicator = IngestionDeduplicator()
        self.ledger_client = ledger_client or LedgerAdjustmentClient()
        self._passes: List[MatchingStrategy] = [
            ExactThreeWayPass(),
            BatchNetSettlementPass(),
            ToleranceWindowPass(),
            TwoWayPendingPass(),
        ]
        self._match_groups: Dict[str, MatchGroup] = {}
        self._breaks: Dict[str, ReconBreak] = {}
        self._open_carry_forward_ids: Set[str] = set()
        self._dup_settlement_ids: Set[str] = set()

    def ingest_batch(
        self,
        raw_payload_bytes: bytes,
        records: Sequence[NormalizedRecord],
        expected_count: Optional[int] = None,
        expected_net_sum: Optional[int] = None,
    ) -> IngestResult:
        res = self.deduplicator.ingest_batch(
            raw_payload_bytes=raw_payload_bytes,
            records=records,
            expected_count=expected_count,
            expected_net_sum=expected_net_sum,
        )
        with self._lock:
            for r in res.duplicate_settlement_records:
                self._dup_settlement_ids.add(r.record_id)
        return res

    def run_reconciliation(
        self,
        run_id: str,
        now_s: int,
        mode: ReconMode = ReconMode.BATCH_3WAY,
        window_start_s: Optional[int] = None,
        window_end_s: Optional[int] = None,
    ) -> ReconReport:
        with self._lock:
            window_records = self.deduplicator.get_active_records(window_start_s, window_end_s)
            # Combine window records with open carry-forward timing items (deduped by record_id)
            pool_map: Dict[str, NormalizedRecord] = {r.record_id: r for r in window_records}
            for rid in list(self._open_carry_forward_ids):
                rec = self.deduplicator.get_record(rid)
                if not rec.superseded:
                    pool_map[rid] = rec

            # Separate duplicate settlements flagged at ingestion so they emit DUPLICATE_SETTLEMENT P0
            dup_records: List[NormalizedRecord] = []
            pool: List[NormalizedRecord] = []
            for r in pool_map.values():
                if r.record_id in self._dup_settlement_ids:
                    dup_records.append(r)
                else:
                    pool.append(r)

            new_groups: List[MatchGroup] = []
            detected_breaks: List[ReconBreak] = []
            consumed: Set[str] = set()

            for dup_r in dup_records:
                rids = (dup_r.record_id,)
                detected_breaks.append(
                    ReconBreak(
                        break_id=_deterministic_break_id(BreakType.DUPLICATE_SETTLEMENT, rids),
                        break_type=BreakType.DUPLICATE_SETTLEMENT,
                        severity=Severity.P0,
                        currency=dup_r.currency,
                        discrepancy_minor=dup_r.net_minor,
                        record_ids=rids,
                        first_seen_s=now_s,
                        last_seen_s=now_s,
                        age_days=0,
                        status=BreakStatus.OPEN,
                        last_run_id=run_id,
                        details=f"Duplicate settlement for correlation_ref={dup_r.correlation_ref}",
                    )
                )
                consumed.add(dup_r.record_id)

            remaining = pool
            for strat in self._passes:
                res = strat.match(remaining, self.config, now_s, run_id, mode)
                new_groups.extend(res.groups)
                detected_breaks.extend(res.detected_breaks)
                consumed.update(res.consumed_ids)
                remaining = [r for r in remaining if r.record_id not in consumed]

            # Classify any unconsumed residual singletons
            for rec in remaining:
                age_s = max(0, now_s - rec.timestamp_s)
                age_days = age_s // 86_400
                if rec.source in (SourceType.PSP, SourceType.BANK):
                    btype = BreakType.MISSING_IN_LEDGER
                    sev = Severity.P0
                    msg = f"{rec.source.value} record {rec.external_tx_id} has no Ledger match"
                else:
                    # Unmatched LEDGER record
                    if mode == ReconMode.STREAMING_2WAY and age_s <= 300:
                        continue  # Allow 5 min propagation lag in streaming
                    btype = BreakType.MISSING_IN_PSP
                    sev = Severity.P1 if age_s > self.config.settlement_sla_s else Severity.P2
                    msg = f"Ledger record {rec.external_tx_id} missing in PSP/Bank"

                rids = (rec.record_id,)
                detected_breaks.append(
                    ReconBreak(
                        break_id=_deterministic_break_id(btype, rids),
                        break_type=btype,
                        severity=sev,
                        currency=rec.currency,
                        discrepancy_minor=rec.net_minor,
                        record_ids=rids,
                        first_seen_s=now_s,
                        last_seen_s=now_s,
                        age_days=age_days,
                        status=BreakStatus.OPEN,
                        last_run_id=run_id,
                        details=msg,
                    )
                )

            # Persist MatchGroups & update open breaks idempotently
            matched_record_ids: Set[str] = set()
            for mg in new_groups:
                self._match_groups[mg.match_id] = mg
                matched_record_ids.update(mg.record_ids)

            # Auto-resolve prior breaks whose records are now fully matched!
            auto_resolved_count = 0
            for brk in self._breaks.values():
                if brk.status in (BreakStatus.OPEN, BreakStatus.ESCALATED):
                    if any(rid in matched_record_ids for rid in brk.record_ids):
                        brk.status = BreakStatus.AUTO_RESOLVED
                        brk.last_seen_s = now_s
                        brk.last_run_id = run_id
                        brk.resolution_note = f"Auto-resolved by run {run_id}"
                        auto_resolved_count += 1
                        for rid in brk.record_ids:
                            self._open_carry_forward_ids.discard(rid)

            # If TIMING_DIFFERENCE aged into MISSING_IN_BANK, supersede old timing break
            new_break_record_sets = {frozenset(b.record_ids): b for b in detected_breaks}
            for brk in self._breaks.values():
                if (
                    brk.break_type == BreakType.TIMING_DIFFERENCE
                    and brk.status == BreakStatus.OPEN
                    and frozenset(brk.record_ids) in new_break_record_sets
                ):
                    newer = new_break_record_sets[frozenset(brk.record_ids)]
                    if newer.break_type != BreakType.TIMING_DIFFERENCE:
                        brk.status = BreakStatus.SUPERSEDED
                        brk.last_run_id = run_id

            # Upsert detected breaks deterministically (idempotent across replays!)
            auto_adjustments = 0
            breaks_by_type: Dict[BreakType, int] = {}
            for brk in detected_breaks:
                breaks_by_type[brk.break_type] = breaks_by_type.get(brk.break_type, 0) + 1
                existing = self._breaks.get(brk.break_id)
                if existing is not None:
                    # Preserve original first_seen_s; skip if manually resolved
                    if existing.status == BreakStatus.RESOLVED_MANUAL:
                        continue
                    existing.last_seen_s = now_s
                    existing.age_days = max(0, (now_s - existing.first_seen_s) // 86_400)
                    existing.last_run_id = run_id
                    existing.status = brk.status
                    existing.severity = brk.severity
                else:
                    self._breaks[brk.break_id] = brk

                # Manage carry-forward pool for TIMING_DIFFERENCE
                if brk.break_type == BreakType.TIMING_DIFFERENCE:
                    for rid in brk.record_ids:
                        self._open_carry_forward_ids.add(rid)

                # Idempotent auto-adjustment for small BANK FEE / rounding discrepancies
                if (
                    brk.break_type == BreakType.AMOUNT_MISMATCH
                    and 0 < brk.discrepancy_minor <= self.config.auto_adjust_fee_limit_minor
                ):
                    adj_key = f"recon_adj:{brk.break_id}"
                    posted = self.ledger_client.post_adjustment_idempotent(
                        idempotency_key=adj_key,
                        currency=brk.currency,
                        amount_minor=brk.discrepancy_minor,
                        reason=f"Auto fee/rounding adjustment for {brk.break_id}",
                    )
                    target_brk = self._breaks[brk.break_id]
                    target_brk.adjustment_idempotency_key = adj_key
                    if posted:
                        auto_adjustments += 1

            open_timing = sum(
                1
                for b in self._breaks.values()
                if b.break_type == BreakType.TIMING_DIFFERENCE and b.status == BreakStatus.OPEN
            )
            open_breaks = sum(
                1
                for b in self._breaks.values()
                if b.break_type != BreakType.TIMING_DIFFERENCE
                and b.status in (BreakStatus.OPEN, BreakStatus.ESCALATED)
            )

            return ReconReport(
                run_id=run_id,
                mode=mode,
                total_evaluated=len(pool_map),
                matched_groups=len(new_groups),
                matched_records=len(matched_record_ids),
                open_timing_count=open_timing,
                open_breaks_count=open_breaks,
                auto_resolved_count=auto_resolved_count,
                breaks_by_type=breaks_by_type,
                auto_adjustments_posted=auto_adjustments,
            )

    def replay_window(
        self,
        window_start_s: int,
        window_end_s: int,
        now_s: int,
        replay_tag: str = "v1",
    ) -> ReconReport:
        run_id = f"replay:{window_start_s}:{window_end_s}:{replay_tag}"
        return self.run_reconciliation(
            run_id=run_id,
            now_s=now_s,
            mode=ReconMode.BATCH_3WAY,
            window_start_s=window_start_s,
            window_end_s=window_end_s,
        )

    def resolve_break(self, break_id: str, note: str) -> ReconBreak:
        with self._lock:
            brk = self._breaks[break_id]
            brk.status = BreakStatus.RESOLVED_MANUAL
            brk.resolution_note = note
            for rid in brk.record_ids:
                self._open_carry_forward_ids.discard(rid)
            return brk

    def get_breaks(self, status: Optional[BreakStatus] = None) -> List[ReconBreak]:
        with self._lock:
            if status is None:
                return list(self._breaks.values())
            return [b for b in self._breaks.values() if b.status == status]


# ---------------------------------------------------------------------------
# Comprehensive Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    print("Running Payment Reconciliation System LLD tests...")
    t0 = 1_700_000_000  # Base epoch seconds
    engine = ReconciliationEngine(
        config=ReconConfig(
            abs_tolerance_minor=2,
            bps_tolerance=5,
            time_window_s=3 * 86_400,
            settlement_sla_s=3 * 86_400,
            auto_adjust_fee_limit_minor=300,
        )
    )

    # 1. Rejection of floats & control total failures
    try:
        NormalizedRecord("r1", SourceType.LEDGER, "tx_1", TxType.CAPTURE, 100.0, 0, 100, "USD", t0)  # type: ignore[arg-type]
        assert False, "Float must be rejected"
    except InvalidAmountError:
        pass

    try:
        engine.ingest_batch(
            b"bad_file",
            [NormalizedRecord("r1", SourceType.LEDGER, "tx_1", TxType.CAPTURE, 1000, 0, 1000, "USD", t0)],
            expected_count=2,
        )
        assert False, "Control count mismatch must fail"
    except ControlTotalMismatchError:
        pass

    # 2. Ingest Ledger + PSP records (1 exact, 2 in batch po_100, 1 timing-delay tx, 1 ghost PSP tx)
    ledger_recs = [
        NormalizedRecord("l_exact", SourceType.LEDGER, "tx_exact", TxType.CAPTURE, 5000, 150, 4850, "USD", t0),
        NormalizedRecord("l_b1", SourceType.LEDGER, "tx_b1", TxType.CAPTURE, 10000, 300, 9700, "USD", t0),
        NormalizedRecord("l_b2", SourceType.LEDGER, "tx_b2", TxType.REFUND, 2000, 0, 2000, "USD", t0),
        NormalizedRecord("l_delay", SourceType.LEDGER, "tx_delay", TxType.CAPTURE, 7500, 200, 7300, "USD", t0),
        NormalizedRecord("l_tol", SourceType.LEDGER, "tx_tol", TxType.CAPTURE, 4000, 100, 3900, "USD", t0),
    ]
    psp_recs = [
        NormalizedRecord("p_exact", SourceType.PSP, "tx_exact", TxType.CAPTURE, 5000, 150, 4850, "USD", t0 + 5),
        NormalizedRecord("p_b1", SourceType.PSP, "tx_b1", TxType.CAPTURE, 10000, 300, 9700, "USD", t0 + 5, payout_batch_id="po_100"),
        NormalizedRecord("p_b2", SourceType.PSP, "tx_b2", TxType.REFUND, 2000, 0, 2000, "USD", t0 + 10, payout_batch_id="po_100"),
        NormalizedRecord("p_delay", SourceType.PSP, "tx_delay", TxType.CAPTURE, 7500, 200, 7300, "USD", t0 + 5),
        # 2 cents FX rounding difference (within tolerance=2)
        NormalizedRecord("p_tol", SourceType.PSP, "tx_tol", TxType.CAPTURE, 4000, 100, 3902, "USD", t0 + 5),
        # Ghost capture in PSP missing in Ledger!
        NormalizedRecord("p_ghost", SourceType.PSP, "tx_ghost", TxType.CAPTURE, 8800, 250, 8550, "USD", t0 + 5),
    ]

    res_l = engine.ingest_batch(b"ledger_day1", ledger_recs, expected_count=5, expected_net_sum=27750)
    assert not res_l.duplicate_file and res_l.accepted_count == 5

    # Duplicate file submission is safely ignored
    res_l_dup = engine.ingest_batch(b"ledger_day1", ledger_recs)
    assert res_l_dup.duplicate_file and res_l_dup.accepted_count == 0

    res_p = engine.ingest_batch(b"psp_day1", psp_recs, expected_count=6)
    assert res_p.accepted_count == 6

    # Duplicate webhook delivery (different file bytes, same record) is deduplicated at record level
    res_p_webhook = engine.ingest_batch(b"webhook_retry_1", [psp_recs[0]])
    assert res_p_webhook.accepted_count == 0 and res_p_webhook.dedup_skipped_count == 1

    # 3. Streaming 2-way run catches `tx_ghost` immediately without false alarms on bank-pending items
    stream_rep = engine.run_reconciliation("stream_1", now_s=t0 + 60, mode=ReconMode.STREAMING_2WAY)
    assert stream_rep.breaks_by_type.get(BreakType.MISSING_IN_LEDGER) == 1
    assert stream_rep.open_timing_count == 0  # Streaming 2-way matches Ledger<->PSP cleanly

    # 4. T+1 Bank settlement file arrives: exact tx, batch po_100 (9700 - 2000 = 7700), tol tx (3901)
    # Note: `tx_delay` is still in-transit (NOT in Bank yet!)
    bank_recs = [
        NormalizedRecord("b_exact", SourceType.BANK, "tx_exact", TxType.CAPTURE, 4850, 0, 4850, "USD", t0 + 86_400),
        NormalizedRecord("b_po100", SourceType.BANK, "wire_po_100", TxType.PAYOUT, 7700, 0, 7700, "USD", t0 + 86_400, payout_batch_id="po_100"),
        NormalizedRecord("b_tol", SourceType.BANK, "tx_tol", TxType.CAPTURE, 3901, 0, 3901, "USD", t0 + 86_400),
    ]
    engine.ingest_batch(b"bank_day1", bank_recs, expected_count=3, expected_net_sum=16451)

    t1_rep = engine.run_reconciliation("batch_day1", now_s=t0 + 86_400, mode=ReconMode.BATCH_3WAY)
    # Matched: exact (3), batch po_100 (5), tol (3) = 11 matched records across 3 groups!
    assert t1_rep.matched_groups == 3
    assert t1_rep.matched_records == 11
    # tx_delay is carried forward quietly as TIMING_DIFFERENCE (INFO)
    assert t1_rep.open_timing_count == 1
    assert t1_rep.breaks_by_type.get(BreakType.TIMING_DIFFERENCE) == 1
    assert t1_rep.breaks_by_type.get(BreakType.MISSING_IN_LEDGER) == 1

    # 5. Now late bank file arrives at T+2 settling `tx_delay`! Replay resolves TIMING_DIFFERENCE automatically
    engine.ingest_batch(
        b"bank_day2_late",
        [NormalizedRecord("b_delay", SourceType.BANK, "tx_delay", TxType.CAPTURE, 7300, 0, 7300, "USD", t0 + 2 * 86_400)],
    )
    replay_rep = engine.replay_window(t0, t0 + 2 * 86_400, now_s=t0 + 2 * 86_400, replay_tag="late_bank")
    assert replay_rep.open_timing_count == 0
    assert replay_rep.auto_resolved_count == 1  # TIMING_DIFFERENCE auto-resolved!

    # 6. Test TIMING_DIFFERENCE -> MISSING_IN_BANK escalation past SLA (> 3 days)
    t_old = t0 - 10 * 86_400
    engine.ingest_batch(
        b"old_stuck_tx",
        [
            NormalizedRecord("l_stuck", SourceType.LEDGER, "tx_stuck", TxType.CAPTURE, 9000, 0, 9000, "USD", t_old),
            NormalizedRecord("p_stuck", SourceType.PSP, "tx_stuck", TxType.CAPTURE, 9000, 0, 9000, "USD", t_old + 5),
        ],
    )
    sla_rep = engine.run_reconciliation("batch_sla", now_s=t0 + 2 * 86_400, mode=ReconMode.BATCH_3WAY)
    assert sla_rep.breaks_by_type.get(BreakType.MISSING_IN_BANK) == 1

    # 7. Test AMOUNT_MISMATCH + Idempotent Ledger Auto-Adjustment across multiple replays
    engine.ingest_batch(
        b"fee_mismatch_batch",
        [
            NormalizedRecord("l_fee", SourceType.LEDGER, "tx_fee", TxType.CAPTURE, 5000, 0, 5000, "USD", t0),
            NormalizedRecord("p_fee", SourceType.PSP, "tx_fee", TxType.CAPTURE, 5000, 0, 5000, "USD", t0),
            # Bank took a $2.50 (250c) wire fee -> exceeds tolerance (2c) but <= auto_adjust_fee_limit (300c)
            NormalizedRecord("b_fee", SourceType.BANK, "tx_fee", TxType.CAPTURE, 5000, 250, 4750, "USD", t0 + 100),
        ],
    )
    r1 = engine.replay_window(t0, t0 + 2 * 86_400, now_s=t0 + 2 * 86_400, replay_tag="adj_1")
    r2 = engine.replay_window(t0, t0 + 2 * 86_400, now_s=t0 + 2 * 86_400, replay_tag="adj_2")
    assert r1.auto_adjustments_posted == 1
    assert r2.auto_adjustments_posted == 0  # Replay did NOT double-post Ledger adjustment!
    assert len(engine.ledger_client.posted_adjustments) == 1

    # 8. Test Duplicate Bank Settlement detection (P0) & Manual Break Resolution
    engine.ingest_batch(
        b"dup_bank_file",
        [
            NormalizedRecord("l_777", SourceType.LEDGER, "order_777", TxType.CAPTURE, 3000, 0, 3000, "USD", t0, correlation_ref="order_777"),
            NormalizedRecord("p_777", SourceType.PSP, "order_777", TxType.CAPTURE, 3000, 0, 3000, "USD", t0, correlation_ref="order_777"),
            NormalizedRecord("b_dup_1", SourceType.BANK, "wire_dup_1", TxType.CAPTURE, 3000, 0, 3000, "USD", t0, correlation_ref="order_777"),
            NormalizedRecord("b_dup_2", SourceType.BANK, "wire_dup_2", TxType.CAPTURE, 3000, 0, 3000, "USD", t0 + 10, correlation_ref="order_777"),
        ],
    )
    dup_rep = engine.run_reconciliation("batch_dup", now_s=t0 + 2 * 86_400, mode=ReconMode.BATCH_3WAY)
    assert dup_rep.breaks_by_type.get(BreakType.DUPLICATE_SETTLEMENT, 0) >= 1

    ghost_breaks = [b for b in engine.get_breaks() if b.break_type == BreakType.MISSING_IN_LEDGER]
    assert len(ghost_breaks) == 1
    resolved = engine.resolve_break(ghost_breaks[0].break_id, "Booked manual capture in ledger JE #991")
    assert resolved.status == BreakStatus.RESOLVED_MANUAL

    print(
        f"All Payment Reconciliation LLD tests passed! "
        f"(total_breaks={len(engine.get_breaks())}, auto_adjustments={len(engine.ledger_client.posted_adjustments)}, "
        f"open_timing={replay_rep.open_timing_count})"
    )


if __name__ == "__main__":
    run_tests()
