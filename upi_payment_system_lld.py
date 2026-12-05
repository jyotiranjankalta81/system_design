"""Low-Level Design (LLD) reference implementation for a UPI-like Payment System.

Covers the core interview pillars using Python 3 standard library only:
1. VPA-to-Bank Resolution (`VpaRegistry`):
   - Resolves `user@handle` -> PSP ID, Bank IFSC, tokenized account ID, masked account,
     and `is_hot_merchant` routing metadata.
2. Central UPI Switch (`UpiSwitch`):
   - Idempotent `txn_id` deduplication across retries.
   - 2-Phase Debit (Remitter Bank) -> Credit (Beneficiary Bank) Saga.
   - Explicit credit failure -> immediate `AUTO_REVERSAL` (`REVERSED`).
   - Credit timeout -> `chk_txn()` status probe -> `REVERSED` (if confirmed uncredited)
     or `DEEMED_APPROVED` (if Beneficiary Bank remains unreachable), resolved later via UDIR!
   - Per-bank `BankCircuitBreaker` isolating slow/down CBS nodes.
3. Hot Merchant Credit Scaling (`HotAccountLedger`):
   - Eliminates single-row lock contention on flash-sale merchant accounts by sharding
     credits across `num_shards` striped virtual sub-accounts (`txn_id` hashed),
     with `flush_hot_shards()` micro-batch consolidation.
   - Strict integer `paise` arithmetic (`int`) — NEVER `float`.
4. Multilateral Deferred Net Settlement (`SettlementEngine`):
   - Computes net interbank positions per settlement cycle and verifies zero-sum conservation.
"""

from __future__ import annotations

import hashlib
import threading
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Enums & Errors
# ---------------------------------------------------------------------------


class TxnStatus(Enum):
    INITIATED = "INITIATED"
    DEBIT_PENDING = "DEBIT_PENDING"
    DEBITED = "DEBITED"
    CREDIT_PENDING = "CREDIT_PENDING"
    CREDITED = "CREDITED"               # Final SUCCESS
    REVERSAL_PENDING = "REVERSAL_PENDING"
    REVERSED = "REVERSED"               # Final REVERSED (Debit rolled back)
    DEEMED_APPROVED = "DEEMED_APPROVED" # Pending UDIR reconciliation
    FAILED = "FAILED"                   # Failed before debit (or debit failed)


class BankCode(Enum):
    OK = "OK"
    INVALID_MPIN = "INVALID_MPIN"
    INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS"
    DAILY_LIMIT_EXCEEDED = "DAILY_LIMIT_EXCEEDED"
    ACCOUNT_FROZEN = "ACCOUNT_FROZEN"
    TIMEOUT = "TIMEOUT"
    NOT_FOUND = "NOT_FOUND"


class UpiError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def validate_paise(amount_paise: int) -> int:
    if not isinstance(amount_paise, int) or isinstance(amount_paise, bool):
        raise UpiError("INVALID_AMOUNT_TYPE", "Amount must be integer paise")
    if amount_paise <= 0:
        raise UpiError("INVALID_AMOUNT", "Amount must be > 0 paise")
    return amount_paise


# ---------------------------------------------------------------------------
# 2. VPA Directory & Resolution
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VpaRecord:
    vpa: str
    psp_id: str
    bank_ifsc: str
    account_id: str
    holder_name: str
    is_hot_merchant: bool = False


@dataclass(frozen=True)
class VpaResolution:
    vpa: str
    psp_id: str
    bank_ifsc: str
    holder_name: str
    masked_account: str
    is_hot_merchant: bool


class VpaRegistry:
    """Handle-aware VPA-to-bank resolution directory."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._by_vpa: Dict[str, VpaRecord] = {}
        self._handle_to_psp: Dict[str, str] = {}

    def register_handle(self, handle: str, psp_id: str) -> None:
        with self._lock:
            self._handle_to_psp[handle.lower()] = psp_id

    def register_vpa(
        self,
        vpa: str,
        bank_ifsc: str,
        account_id: str,
        holder_name: str,
        is_hot_merchant: bool = False,
    ) -> VpaRecord:
        norm = vpa.strip().lower()
        if "@" not in norm:
            raise UpiError("INVALID_VPA", f"Malformed VPA: {vpa}")
        _, handle = norm.split("@", 1)
        with self._lock:
            psp_id = self._handle_to_psp.get(handle)
            if psp_id is None:
                raise UpiError("UNKNOWN_HANDLE", f"Unregistered PSP handle @{handle}")
            rec = VpaRecord(
                vpa=norm,
                psp_id=psp_id,
                bank_ifsc=bank_ifsc,
                account_id=account_id,
                holder_name=holder_name,
                is_hot_merchant=is_hot_merchant,
            )
            self._by_vpa[norm] = rec
            return rec

    def resolve_public(self, vpa: str) -> VpaResolution:
        rec = self._get_record(vpa)
        masked = f"XXXX{rec.account_id[-4:]}" if len(rec.account_id) >= 4 else "XXXX"
        return VpaResolution(
            vpa=rec.vpa,
            psp_id=rec.psp_id,
            bank_ifsc=rec.bank_ifsc,
            holder_name=rec.holder_name,
            masked_account=masked,
            is_hot_merchant=rec.is_hot_merchant,
        )

    def _get_record(self, vpa: str) -> VpaRecord:
        norm = vpa.strip().lower()
        with self._lock:
            rec = self._by_vpa.get(norm)
            if rec is None:
                raise UpiError("VPA_NOT_FOUND", f"VPA {vpa} not found")
            return rec


# ---------------------------------------------------------------------------
# 3. Hot-Merchant Sharded Account Ledger (Bank CBS Storage Layer)
# ---------------------------------------------------------------------------


class HotAccountLedger:
    """Bank account ledger supporting normal accounts + sharded virtual sub-accounts
    for hot merchants to eliminate single-row lock contention.
    """

    def __init__(self, num_shards: int = 32) -> None:
        self.num_shards = num_shards
        self._acct_locks: Dict[str, threading.Lock] = {}
        self._meta_lock = threading.Lock()
        self._balances: Dict[str, int] = {}
        self._mpin_hashes: Dict[str, str] = {}
        self._daily_debits: Dict[str, int] = defaultdict(int)
        self._daily_limit_paise: int = 10_000_000  # Rs 1,00,000 = 10,000,000 paise

        # Sharded sub-account buckets for hot merchants: (account_id, shard_idx) -> paise
        self._shard_locks: List[threading.Lock] = [threading.Lock() for _ in range(num_shards)]
        self._shard_balances: Dict[Tuple[str, int], int] = defaultdict(int)

    def _lock_for(self, account_id: str) -> threading.Lock:
        with self._meta_lock:
            if account_id not in self._acct_locks:
                self._acct_locks[account_id] = threading.Lock()
            return self._acct_locks[account_id]

    def create_account(self, account_id: str, initial_paise: int, mpin: str = "123456") -> None:
        if initial_paise < 0:
            raise UpiError("INVALID_BALANCE", "Initial balance cannot be negative")
        with self._lock_for(account_id):
            self._balances[account_id] = initial_paise
            self._mpin_hashes[account_id] = hashlib.sha256(mpin.encode("utf-8")).hexdigest()

    def debit(self, account_id: str, amount_paise: int, mpin: str) -> BankCode:
        validate_paise(amount_paise)
        with self._lock_for(account_id):
            if account_id not in self._balances:
                return BankCode.NOT_FOUND
            mpin_hash = hashlib.sha256(mpin.encode("utf-8")).hexdigest()
            if self._mpin_hashes[account_id] != mpin_hash:
                return BankCode.INVALID_MPIN
            if self._daily_debits[account_id] + amount_paise > self._daily_limit_paise:
                return BankCode.DAILY_LIMIT_EXCEEDED
            if self._balances[account_id] < amount_paise:
                return BankCode.INSUFFICIENT_FUNDS
            self._balances[account_id] -= amount_paise
            self._daily_debits[account_id] += amount_paise
            return BankCode.OK

    def credit(self, account_id: str, amount_paise: int, txn_id: str, is_hot: bool = False) -> BankCode:
        validate_paise(amount_paise)
        if is_hot:
            # Shard across K sub-buckets to avoid locking the single master account row!
            shard = int(hashlib.sha256(txn_id.encode("utf-8")).hexdigest(), 16) % self.num_shards
            with self._shard_locks[shard]:
                self._shard_balances[(account_id, shard)] += amount_paise
            return BankCode.OK

        with self._lock_for(account_id):
            if account_id not in self._balances:
                return BankCode.NOT_FOUND
            self._balances[account_id] += amount_paise
            return BankCode.OK

    def reverse_debit(self, account_id: str, amount_paise: int) -> BankCode:
        validate_paise(amount_paise)
        with self._lock_for(account_id):
            if account_id not in self._balances:
                return BankCode.NOT_FOUND
            self._balances[account_id] += amount_paise
            self._daily_debits[account_id] = max(0, self._daily_debits[account_id] - amount_paise)
            return BankCode.OK

    def flush_hot_shards(self, account_id: str) -> int:
        """Micro-batch flusher consolidating sharded virtual credits into master account."""
        total_flushed = 0
        for shard in range(self.num_shards):
            with self._shard_locks[shard]:
                key = (account_id, shard)
                amt = self._shard_balances.get(key, 0)
                if amt > 0:
                    self._shard_balances[key] = 0
                    total_flushed += amt
        if total_flushed > 0:
            with self._lock_for(account_id):
                self._balances[account_id] = self._balances.get(account_id, 0) + total_flushed
        return total_flushed

    def total_balance(self, account_id: str) -> int:
        with self._lock_for(account_id):
            master = self._balances.get(account_id, 0)
        shard_sum = 0
        for shard in range(self.num_shards):
            with self._shard_locks[shard]:
                shard_sum += self._shard_balances.get((account_id, shard), 0)
        return master + shard_sum


# ---------------------------------------------------------------------------
# 4. Bank CBS Simulator (Idempotent per txn_id + Timeout/Failure Injection)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BankResp:
    code: BankCode
    bank_ref: Optional[str] = None


class BankCbs:
    """Core Banking System adapter with strict per-txn_id idempotency."""

    def __init__(self, ifsc: str, num_shards: int = 32) -> None:
        self.ifsc = ifsc
        self.ledger = HotAccountLedger(num_shards=num_shards)
        self._lock = threading.Lock()
        self._debit_log: Dict[str, BankResp] = {}
        self._credit_log: Dict[str, BankResp] = {}
        self._reversal_log: Dict[str, BankResp] = {}

        # Fault-injection knobs for deterministic testing
        self.forced_credit_error: Optional[BankCode] = None
        self.forced_chk_txn_timeout: bool = False
        self.timeout_commits_credit_remotely: bool = False

    def req_debit(self, txn_id: str, account_id: str, amount_paise: int, mpin: str) -> BankResp:
        with self._lock:
            if txn_id in self._debit_log:
                return self._debit_log[txn_id]
        code = self.ledger.debit(account_id, amount_paise, mpin)
        resp = BankResp(code, f"{self.ifsc}_D_{uuid.uuid4().hex[:8]}" if code == BankCode.OK else None)
        with self._lock:
            # Double-check under lock to avoid race
            if txn_id in self._debit_log:
                return self._debit_log[txn_id]
            self._debit_log[txn_id] = resp
            return resp

    def req_credit(
        self, txn_id: str, account_id: str, amount_paise: int, is_hot: bool = False
    ) -> BankResp:
        with self._lock:
            if txn_id in self._credit_log:
                return self._credit_log[txn_id]
            forced = self.forced_credit_error

        if forced == BankCode.TIMEOUT:
            if self.timeout_commits_credit_remotely:
                # Simulate bank committing credit internally right before network response dropped!
                self.ledger.credit(account_id, amount_paise, txn_id, is_hot=is_hot)
                with self._lock:
                    self._credit_log[txn_id] = BankResp(BankCode.OK, f"{self.ifsc}_C_LATE")
            return BankResp(BankCode.TIMEOUT, None)

        if forced is not None:
            resp = BankResp(forced, None)
            with self._lock:
                self._credit_log[txn_id] = resp
            return resp

        code = self.ledger.credit(account_id, amount_paise, txn_id, is_hot=is_hot)
        resp = BankResp(code, f"{self.ifsc}_C_{uuid.uuid4().hex[:8]}" if code == BankCode.OK else None)
        with self._lock:
            if txn_id in self._credit_log:
                return self._credit_log[txn_id]
            self._credit_log[txn_id] = resp
            return resp

    def req_reversal(self, txn_id: str, account_id: str, amount_paise: int) -> BankResp:
        with self._lock:
            if txn_id in self._reversal_log:
                return self._reversal_log[txn_id]
            debit_resp = self._debit_log.get(txn_id)
            if debit_resp is None or debit_resp.code != BankCode.OK:
                resp = BankResp(BankCode.NOT_FOUND, None)
                self._reversal_log[txn_id] = resp
                return resp

        code = self.ledger.reverse_debit(account_id, amount_paise)
        resp = BankResp(code, f"{self.ifsc}_R_{uuid.uuid4().hex[:8]}" if code == BankCode.OK else None)
        with self._lock:
            self._reversal_log[txn_id] = resp
            return resp

    def chk_txn(self, txn_id: str, leg: str = "CREDIT") -> BankResp:
        with self._lock:
            if self.forced_chk_txn_timeout:
                return BankResp(BankCode.TIMEOUT, None)
            if leg == "CREDIT":
                return self._credit_log.get(txn_id, BankResp(BankCode.NOT_FOUND, None))
            return self._debit_log.get(txn_id, BankResp(BankCode.NOT_FOUND, None))


# ---------------------------------------------------------------------------
# 5. Per-Bank Circuit Breaker
# ---------------------------------------------------------------------------


class BankCircuitBreaker:
    def __init__(self, failure_threshold: int = 5, cooldown_sec: float = 30.0) -> None:
        self.failure_threshold = failure_threshold
        self.cooldown_sec = cooldown_sec
        self._lock = threading.Lock()
        self._consecutive_timeouts = 0
        self._open_until = 0.0

    def allow(self, now: Optional[float] = None) -> bool:
        ts = now if now is not None else time.time()
        with self._lock:
            return ts >= self._open_until

    def record_ok(self) -> None:
        with self._lock:
            self._consecutive_timeouts = 0
            self._open_until = 0.0

    def record_timeout(self, now: Optional[float] = None) -> None:
        ts = now if now is not None else time.time()
        with self._lock:
            self._consecutive_timeouts += 1
            if self._consecutive_timeouts >= self.failure_threshold:
                self._open_until = ts + self.cooldown_sec


# ---------------------------------------------------------------------------
# 6. Central UPI Switch & Multilateral Net Settlement Engine
# ---------------------------------------------------------------------------


@dataclass
class PayRequest:
    txn_id: str
    payer_vpa: str
    payee_vpa: str
    amount_paise: int
    mpin: str
    settlement_cycle: str = "2026-12-05-C1"


@dataclass
class SwitchTransaction:
    txn_id: str
    rrn: str
    payer_vpa: str
    payee_vpa: str
    remitter_bank: str
    beneficiary_bank: str
    payer_account: str
    payee_account: str
    amount_paise: int
    settlement_cycle: str
    status: TxnStatus
    failure_reason: str = ""
    version: int = 1


@dataclass
class SettlementReport:
    cycle_id: str
    settled_txn_count: int
    total_volume_paise: int
    net_position_by_bank: Dict[str, int]  # +ve = net receiver (RTGS credit), -ve = net payer (RTGS debit)

    @property
    def is_zero_sum(self) -> bool:
        return sum(self.net_position_by_bank.values()) == 0


class SettlementEngine:
    @staticmethod
    def compute_multilateral_netting(
        cycle_id: str, txns: List[SwitchTransaction]
    ) -> SettlementReport:
        net: Dict[str, int] = defaultdict(int)
        count = 0
        volume = 0
        for t in txns:
            if t.settlement_cycle == cycle_id and t.status == TxnStatus.CREDITED:
                net[t.remitter_bank] -= t.amount_paise
                net[t.beneficiary_bank] += t.amount_paise
                count += 1
                volume += t.amount_paise
        return SettlementReport(
            cycle_id=cycle_id,
            settled_txn_count=count,
            total_volume_paise=volume,
            net_position_by_bank=dict(net),
        )


class UpiSwitch:
    """Central Switch coordinating VPA lookup, 2-phase debit/credit, reversal & UDIR."""

    def __init__(self, vpa_registry: VpaRegistry, banks: Dict[str, BankCbs]) -> None:
        self.vpa_registry = vpa_registry
        self.banks = banks
        self._breakers: Dict[str, BankCircuitBreaker] = {
            ifsc: BankCircuitBreaker() for ifsc in banks
        }
        self._lock = threading.Lock()
        self._txns: Dict[str, SwitchTransaction] = {}

    def resolve_vpa(self, vpa: str) -> VpaResolution:
        return self.vpa_registry.resolve_public(vpa)

    def process_pay(self, req: PayRequest) -> SwitchTransaction:
        validate_paise(req.amount_paise)
        if req.payer_vpa.strip().lower() == req.payee_vpa.strip().lower():
            raise UpiError("SELF_TRANSFER_DISALLOWED", "Payer and payee VPA must differ")

        # Idempotent deduplication by txn_id
        with self._lock:
            existing = self._txns.get(req.txn_id)
            if existing is not None:
                return SwitchTransaction(**existing.__dict__)

        payer_rec = self.vpa_registry._get_record(req.payer_vpa)
        payee_rec = self.vpa_registry._get_record(req.payee_vpa)

        if not self._breakers[payer_rec.bank_ifsc].allow():
            raise UpiError("REMITTER_BANK_CIRCUIT_OPEN", f"Bank {payer_rec.bank_ifsc} unavailable")
        if not self._breakers[payee_rec.bank_ifsc].allow():
            raise UpiError("BENEFICIARY_BANK_CIRCUIT_OPEN", f"Bank {payee_rec.bank_ifsc} unavailable")

        rrn = f"{int(time.time()) % 1000000:06d}{uuid.uuid4().int % 1000000:06d}"
        txn = SwitchTransaction(
            txn_id=req.txn_id,
            rrn=rrn,
            payer_vpa=payer_rec.vpa,
            payee_vpa=payee_rec.vpa,
            remitter_bank=payer_rec.bank_ifsc,
            beneficiary_bank=payee_rec.bank_ifsc,
            payer_account=payer_rec.account_id,
            payee_account=payee_rec.account_id,
            amount_paise=req.amount_paise,
            settlement_cycle=req.settlement_cycle,
            status=TxnStatus.DEBIT_PENDING,
        )
        with self._lock:
            if req.txn_id in self._txns:
                return SwitchTransaction(**self._txns[req.txn_id].__dict__)
            self._txns[req.txn_id] = txn

        rem_bank = self.banks[payer_rec.bank_ifsc]
        ben_bank = self.banks[payee_rec.bank_ifsc]

        # Phase 1: Remitter Debit
        debit_resp = rem_bank.req_debit(req.txn_id, payer_rec.account_id, req.amount_paise, req.mpin)
        if debit_resp.code != BankCode.OK:
            with self._lock:
                cur = self._txns[req.txn_id]
                cur.status = TxnStatus.FAILED
                cur.failure_reason = debit_resp.code.value
                cur.version += 1
                return SwitchTransaction(**cur.__dict__)

        with self._lock:
            cur = self._txns[req.txn_id]
            cur.status = TxnStatus.CREDIT_PENDING
            cur.version += 1

        # Phase 2: Beneficiary Credit
        credit_resp = ben_bank.req_credit(
            req.txn_id,
            payee_rec.account_id,
            req.amount_paise,
            is_hot=payee_rec.is_hot_merchant,
        )

        if credit_resp.code == BankCode.OK:
            self._breakers[payee_rec.bank_ifsc].record_ok()
            with self._lock:
                cur = self._txns[req.txn_id]
                cur.status = TxnStatus.CREDITED
                cur.version += 1
                return SwitchTransaction(**cur.__dict__)

        if credit_resp.code != BankCode.TIMEOUT:
            # Explicit failure (e.g. ACCOUNT_FROZEN): immediate Auto-Reversal!
            return self._execute_auto_reversal(req.txn_id, credit_resp.code.value)

        # Credit timed out -> probe with ChkTxn before deciding Reversal vs Deemed Approved!
        self._breakers[payee_rec.bank_ifsc].record_timeout()
        chk_resp = ben_bank.chk_txn(req.txn_id, leg="CREDIT")
        if chk_resp.code == BankCode.OK:
            with self._lock:
                cur = self._txns[req.txn_id]
                cur.status = TxnStatus.CREDITED
                cur.version += 1
                return SwitchTransaction(**cur.__dict__)
        if chk_resp.code != BankCode.TIMEOUT:
            # Confirmed NOT credited at Beneficiary Bank -> safe to reverse Remitter!
            return self._execute_auto_reversal(req.txn_id, f"CREDIT_TIMEOUT_CONFIRMED_{chk_resp.code.value}")

        # ChkTxn ALSO timed out -> Beneficiary Bank unreachable -> DEEMED_APPROVED!
        with self._lock:
            cur = self._txns[req.txn_id]
            cur.status = TxnStatus.DEEMED_APPROVED
            cur.failure_reason = "BENEFICIARY_TIMEOUT_PENDING_UDIR"
            cur.version += 1
            return SwitchTransaction(**cur.__dict__)

    def _execute_auto_reversal(self, txn_id: str, reason: str) -> SwitchTransaction:
        with self._lock:
            cur = self._txns[txn_id]
            cur.status = TxnStatus.REVERSAL_PENDING
            cur.failure_reason = reason
            rem_bank_ifsc = cur.remitter_bank
            payer_acct = cur.payer_account
            amt = cur.amount_paise

        rev_resp = self.banks[rem_bank_ifsc].req_reversal(txn_id, payer_acct, amt)
        with self._lock:
            cur = self._txns[txn_id]
            if rev_resp.code == BankCode.OK:
                cur.status = TxnStatus.REVERSED
            cur.version += 1
            return SwitchTransaction(**cur.__dict__)

    def udir_resolve_deemed(self, txn_id: str) -> SwitchTransaction:
        """UDIR / T+0 Reconciliation resolves DEEMED_APPROVED once Beneficiary Bank recovers."""
        with self._lock:
            cur = self._txns.get(txn_id)
            if cur is None:
                raise UpiError("TXN_NOT_FOUND", f"Unknown txn {txn_id}")
            if cur.status != TxnStatus.DEEMED_APPROVED:
                return SwitchTransaction(**cur.__dict__)
            ben_ifsc = cur.beneficiary_bank

        chk = self.banks[ben_ifsc].chk_txn(txn_id, leg="CREDIT")
        if chk.code == BankCode.OK:
            self._breakers[ben_ifsc].record_ok()
            with self._lock:
                cur = self._txns[txn_id]
                cur.status = TxnStatus.CREDITED
                cur.failure_reason = ""
                cur.version += 1
                return SwitchTransaction(**cur.__dict__)
        if chk.code in (BankCode.NOT_FOUND, BankCode.ACCOUNT_FROZEN):
            self._breakers[ben_ifsc].record_ok()
            return self._execute_auto_reversal(txn_id, "UDIR_CONFIRMED_UNCREDITED")
        return self.get_txn(txn_id)

    def get_txn(self, txn_id: str) -> SwitchTransaction:
        with self._lock:
            cur = self._txns[txn_id]
            return SwitchTransaction(**cur.__dict__)

    def run_settlement_cycle(self, cycle_id: str) -> SettlementReport:
        with self._lock:
            snapshot = [SwitchTransaction(**t.__dict__) for t in self._txns.values()]
        return SettlementEngine.compute_multilateral_netting(cycle_id, snapshot)


# ---------------------------------------------------------------------------
# 7. Comprehensive Self-Tests
# ---------------------------------------------------------------------------


def run_tests() -> None:
    reg = VpaRegistry()
    reg.register_handle("okaxis", "GPAY_AXIS")
    reg.register_handle("ybl", "PHONEPE_YES")
    reg.register_handle("okicici", "AMAZON_ICICI")

    axis = BankCbs("UTIB0000001")
    yesb = BankCbs("YESB0000002")
    icici = BankCbs("ICIC0000003", num_shards=32)

    axis.ledger.create_account("ACCT_ALICE", 500_000, mpin="246810")  # Rs 5,000.00
    yesb.ledger.create_account("ACCT_BOB", 100_000, mpin="112233")    # Rs 1,000.00
    icici.ledger.create_account("ACCT_FLIPKART", 0, mpin="999999")

    reg.register_vpa("alice@okaxis", "UTIB0000001", "ACCT_ALICE", "Alice Rao")
    reg.register_vpa("bob@ybl", "YESB0000002", "ACCT_BOB", "Bob Verma")
    reg.register_vpa(
        "flipkart@okicici", "ICIC0000003", "ACCT_FLIPKART", "Flipkart India", is_hot_merchant=True
    )

    switch = UpiSwitch(reg, {"UTIB0000001": axis, "YESB0000002": yesb, "ICIC0000003": icici})

    # 1. VPA resolution masks raw account ID
    vpa_info = switch.resolve_vpa("bob@ybl")
    assert vpa_info.holder_name == "Bob Verma"
    assert vpa_info.masked_account == "XXXX_BOB"
    assert vpa_info.bank_ifsc == "YESB0000002"

    # 2. Happy path P2P Pay + Idempotent duplicate txn_id retry
    t1 = switch.process_pay(PayRequest("txn_1", "alice@okaxis", "bob@ybl", 125_000, "246810"))
    assert t1.status == TxnStatus.CREDITED
    assert axis.ledger.total_balance("ACCT_ALICE") == 375_000
    assert yesb.ledger.total_balance("ACCT_BOB") == 225_000

    # Duplicate retry with same txn_id must NOT double-debit!
    t1_dup = switch.process_pay(PayRequest("txn_1", "alice@okaxis", "bob@ybl", 125_000, "246810"))
    assert t1_dup.status == TxnStatus.CREDITED
    assert axis.ledger.total_balance("ACCT_ALICE") == 375_000

    # 3. Wrong MPIN fails before debit
    t_bad_mpin = switch.process_pay(PayRequest("txn_2", "alice@okaxis", "bob@ybl", 10_000, "000000"))
    assert t_bad_mpin.status == TxnStatus.FAILED
    assert t_bad_mpin.failure_reason == "INVALID_MPIN"
    assert axis.ledger.total_balance("ACCT_ALICE") == 375_000

    # 4. Explicit Beneficiary Credit Failure -> Immediate AUTO_REVERSAL
    yesb.forced_credit_error = BankCode.ACCOUNT_FROZEN
    t_rev = switch.process_pay(PayRequest("txn_3", "alice@okaxis", "bob@ybl", 50_000, "246810"))
    assert t_rev.status == TxnStatus.REVERSED
    assert axis.ledger.total_balance("ACCT_ALICE") == 375_000  # Fully reversed!
    assert yesb.ledger.total_balance("ACCT_BOB") == 225_000
    yesb.forced_credit_error = None

    # 5. Beneficiary Timeout + ChkTxn confirms NOT credited -> Auto-Reversal
    yesb.forced_credit_error = BankCode.TIMEOUT
    yesb.timeout_commits_credit_remotely = False
    yesb.forced_chk_txn_timeout = False
    t_to_rev = switch.process_pay(PayRequest("txn_4", "alice@okaxis", "bob@ybl", 40_000, "246810"))
    assert t_to_rev.status == TxnStatus.REVERSED
    assert axis.ledger.total_balance("ACCT_ALICE") == 375_000
    yesb.forced_credit_error = None

    # 6. Beneficiary Timeout + ChkTxn ALSO times out -> DEEMED_APPROVED -> UDIR resolves CREDITED!
    yesb.forced_credit_error = BankCode.TIMEOUT
    yesb.timeout_commits_credit_remotely = True
    yesb.forced_chk_txn_timeout = True
    t_deemed = switch.process_pay(PayRequest("txn_5", "alice@okaxis", "bob@ybl", 25_000, "246810"))
    assert t_deemed.status == TxnStatus.DEEMED_APPROVED
    assert axis.ledger.total_balance("ACCT_ALICE") == 350_000

    # Later, Beneficiary Bank recovers and UDIR checks status -> confirmed credited!
    yesb.forced_credit_error = None
    yesb.forced_chk_txn_timeout = False
    t_udir = switch.udir_resolve_deemed("txn_5")
    assert t_udir.status == TxnStatus.CREDITED
    assert yesb.ledger.total_balance("ACCT_BOB") == 250_000

    # 7. Hot Merchant Flash Sale (200 concurrent payments into sharded virtual sub-accounts)
    for i in range(200):
        acct = f"ACCT_BUYER_{i}"
        axis.ledger.create_account(acct, 10_000, mpin="111111")
        reg.register_vpa(f"buyer{i}@okaxis", "UTIB0000001", acct, f"Buyer {i}")

    def send_hot_payment(idx: int) -> TxnStatus:
        res = switch.process_pay(
            PayRequest(f"hot_txn_{idx}", f"buyer{idx}@okaxis", "flipkart@okicici", 5_000, "111111")
        )
        return res.status

    with ThreadPoolExecutor(max_workers=24) as pool:
        statuses = list(pool.map(send_hot_payment, range(200)))

    assert all(s == TxnStatus.CREDITED for s in statuses)
    assert icici.ledger.total_balance("ACCT_FLIPKART") == 200 * 5_000
    flushed = icici.ledger.flush_hot_shards("ACCT_FLIPKART")
    assert flushed == 200 * 5_000
    assert icici.ledger.total_balance("ACCT_FLIPKART") == 200 * 5_000

    # 8. Multilateral Deferred Net Settlement Cycle (Zero-Sum Conservation)
    report = switch.run_settlement_cycle("2026-12-05-C1")
    assert report.is_zero_sum
    # Alice->Bob (125k + 25k = 150k) + 200 buyers->Flipkart (1,000,000) = 1,150,000 paise
    assert report.total_volume_paise == 150_000 + 1_000_000
    assert report.net_position_by_bank["UTIB0000001"] == -1_150_000
    assert report.net_position_by_bank["YESB0000002"] == 150_000
    assert report.net_position_by_bank["ICIC0000003"] == 1_000_000

    # 9. Bank Circuit Breaker trips after repeated timeouts
    yesb.forced_credit_error = BankCode.TIMEOUT
    yesb.timeout_commits_credit_remotely = False
    yesb.forced_chk_txn_timeout = True
    for j in range(5):
        switch.process_pay(PayRequest(f"cb_txn_{j}", "alice@okaxis", "bob@ybl", 100, "246810"))
    try:
        switch.process_pay(PayRequest("cb_txn_blocked", "alice@okaxis", "bob@ybl", 100, "246810"))
        raise AssertionError("Expected BENEFICIARY_BANK_CIRCUIT_OPEN")
    except UpiError as err:
        assert err.code == "BENEFICIARY_BANK_CIRCUIT_OPEN"

    print("ALL UPI PAYMENT SYSTEM LLD TESTS PASSED! Zero-sum settlement verified.")


if __name__ == "__main__":
    run_tests()
