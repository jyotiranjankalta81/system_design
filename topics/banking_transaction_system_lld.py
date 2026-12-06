"""Low-Level Design (LLD) reference implementation for a Core Banking Transaction System.

Covers:
1. ACID Double-Entry Core Banking Ledger:
   - Customer sub-ledgers + General Ledger (GL) accounts (`SUM(debits) == SUM(credits)`).
   - Integer minor units (`int` cents) — zero floats.
2. Serializable Snapshot Isolation (`SsiTransactionManager`):
   - Snapshot reads + read-set version validation + write-set validation.
   - Prevents classic Snapshot Isolation write-skew (e.g., two concurrent transactions
     reading linked Checking + Savings accounts and violating a joint minimum balance).
3. Overdraft, Lien, Freeze & Velocity Guards (`AccountGuard`):
   - `ACTIVE`, `DEBIT_FROZEN` (allows credits, blocks debits), `FROZEN`, `CLOSED`.
   - `spendable_minor = balance_minor - lien_minor + overdraft_limit_minor`.
4. Tamper-Evident Cryptographic Audit Log (`CryptographicAuditLog`):
   - Monotonic SHA-256 hash chain + HMAC-SHA256 signatures.
   - `verify_chain()` detects any alteration, deletion, or insertion.
5. RBAC, mTLS & PCI-DSS Security (`AccessController`):
   - Validates mTLS service identity (`trusted_mtls_peers`) + RBAC role permissions.
   - Tokenizes/masks PANs in audit metadata and blocks raw CVV persistence.
6. Inter-Bank Clearing (`InterBankClearingService`):
   - `CLEARING_PENDING` (parked in `GL_CLEARING_SUSPENSE`) -> `SETTLED` (to `GL_NOSTRO`)
     or `RETURNED` (bounce reversal back to customer).
7. Hot GL Account Aggregation (`HotGlAggregator`):
   - Shards hot central GLs (`GL_FEE_INCOME#0..K-1`) and rolls them up into `#master`.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import random
import re
import threading
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, TypeVar

T = TypeVar("T")


# ---------------------------------------------------------------------------
# 1. Domain Exceptions
# ---------------------------------------------------------------------------


class BankingError(Exception):
    pass


class SecurityViolationError(BankingError):
    """Raised on mTLS, RBAC, or PCI-DSS policy violations."""


class AccountGuardError(BankingError):
    """Raised on freeze, lien, overdraft, or daily limit breaches."""


class SerializationConflictError(BankingError):
    """Raised by SSI when a read-write conflict / write-skew cycle is detected."""


class AuditTamperError(BankingError):
    """Raised when cryptographic audit chain verification fails."""


class IdempotencyError(BankingError):
    pass


# ---------------------------------------------------------------------------
# 2. Security Models (mTLS, RBAC, PCI-DSS)
# ---------------------------------------------------------------------------


class Role(Enum):
    CUSTOMER = "CUSTOMER"
    TELLER = "TELLER"
    SETTLEMENT_ENGINE = "SETTLEMENT_ENGINE"
    COMPLIANCE_OFFICER = "COMPLIANCE_OFFICER"
    AUDITOR = "AUDITOR"


class Permission(Enum):
    POST_CUSTOMER_TX = "POST_CUSTOMER_TX"
    PLACE_LIEN = "PLACE_LIEN"
    FREEZE_ACCOUNT = "FREEZE_ACCOUNT"
    CLEAR_INTERBANK = "CLEAR_INTERBANK"
    ROLLUP_GL = "ROLLUP_GL"
    READ_AUDIT = "READ_AUDIT"


ROLE_PERMISSIONS: Dict[Role, Set[Permission]] = {
    Role.CUSTOMER: {Permission.POST_CUSTOMER_TX},
    Role.TELLER: {Permission.POST_CUSTOMER_TX},
    Role.SETTLEMENT_ENGINE: {
        Permission.POST_CUSTOMER_TX,
        Permission.CLEAR_INTERBANK,
        Permission.ROLLUP_GL,
    },
    Role.COMPLIANCE_OFFICER: {Permission.PLACE_LIEN, Permission.FREEZE_ACCOUNT, Permission.READ_AUDIT},
    Role.AUDITOR: {Permission.READ_AUDIT},
}


@dataclass(frozen=True)
class AuthContext:
    actor_id: str
    role: Role
    mtls_spiffe_id: str


class AccessController:
    """Enforces mTLS peer identity, RBAC permissions, and PCI-DSS data hygiene."""

    PAN_RE = re.compile(r"\b(?:\d[ -]*?){13,19}\b")

    def __init__(self, trusted_mtls_peers: Set[str]) -> None:
        self._trusted_peers = set(trusted_mtls_peers)

    def authorize(self, ctx: AuthContext, required: Permission) -> None:
        if ctx.mtls_spiffe_id not in self._trusted_peers:
            raise SecurityViolationError(f"Untrusted mTLS peer: '{ctx.mtls_spiffe_id}'")
        allowed = ROLE_PERMISSIONS.get(ctx.role, set())
        if required not in allowed:
            raise SecurityViolationError(
                f"RBAC denied: role={ctx.role.value} lacks {required.value}"
            )

    @classmethod
    def sanitize_pci_metadata(cls, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Rejects raw CVV storage and masks any raw PAN strings (PCI-DSS)."""
        cleaned: Dict[str, Any] = {}
        for k, v in metadata.items():
            lower_k = k.lower()
            if "cvv" in lower_k or "cvc" in lower_k:
                raise SecurityViolationError("PCI-DSS violation: CVV must never be stored or logged.")
            if isinstance(v, str) and ("pan" in lower_k or "card_number" in lower_k):
                digits = re.sub(r"\D", "", v)
                if len(digits) >= 12:
                    cleaned[k] = f"****-****-****-{digits[-4:]}"
                    continue
            if isinstance(v, str) and cls.PAN_RE.search(v):
                cleaned[k] = cls.PAN_RE.sub(lambda m: f"****{re.sub(r'\\D', '', m.group(0))[-4:]}", v)
            else:
                cleaned[k] = v
        return cleaned


# ---------------------------------------------------------------------------
# 3. Core Banking Models & Account Guards
# ---------------------------------------------------------------------------


class AccountClass(Enum):
    CUSTOMER = "CUSTOMER"
    ASSET = "ASSET"
    LIABILITY = "LIABILITY"
    REVENUE = "REVENUE"
    SUSPENSE = "SUSPENSE"


class AccountStatus(Enum):
    ACTIVE = "ACTIVE"
    DEBIT_FROZEN = "DEBIT_FROZEN"
    FROZEN = "FROZEN"
    CLOSED = "CLOSED"


class ClearingStatus(Enum):
    CLEARING_PENDING = "CLEARING_PENDING"
    SETTLED = "SETTLED"
    RETURNED = "RETURNED"


@dataclass
class BankAccount:
    account_id: str
    owner_id: str
    account_class: AccountClass
    currency: str
    balance_minor: int = 0
    lien_minor: int = 0
    overdraft_limit_minor: int = 0
    daily_debit_used_minor: int = 0
    daily_debit_limit_minor: int = 1_000_000
    status: AccountStatus = AccountStatus.ACTIVE
    version: int = 0

    @property
    def spendable_minor(self) -> int:
        return self.balance_minor - self.lien_minor + self.overdraft_limit_minor

    def clone(self) -> "BankAccount":
        return BankAccount(
            account_id=self.account_id,
            owner_id=self.owner_id,
            account_class=self.account_class,
            currency=self.currency,
            balance_minor=self.balance_minor,
            lien_minor=self.lien_minor,
            overdraft_limit_minor=self.overdraft_limit_minor,
            daily_debit_used_minor=self.daily_debit_used_minor,
            daily_debit_limit_minor=self.daily_debit_limit_minor,
            status=self.status,
            version=self.version,
        )


@dataclass(frozen=True)
class Posting:
    account_id: str
    direction: int  # -1 = DEBIT, +1 = CREDIT
    amount_minor: int
    balance_after_minor: int


@dataclass(frozen=True)
class JournalEntry:
    journal_id: str
    idempotency_key: str
    tx_type: str
    currency: str
    actor_id: str
    postings: Tuple[Posting, ...]
    created_at: float = field(default_factory=time.time)


@dataclass
class ClearingInstruction:
    clearing_id: str
    account_id: str
    rail: str  # ACH | FEDNOW | SWIFT
    currency: str
    amount_minor: int
    status: ClearingStatus
    suspense_account_id: str
    return_reason: Optional[str] = None

    def clone(self) -> "ClearingInstruction":
        return ClearingInstruction(
            clearing_id=self.clearing_id,
            account_id=self.account_id,
            rail=self.rail,
            currency=self.currency,
            amount_minor=self.amount_minor,
            status=self.status,
            suspense_account_id=self.suspense_account_id,
            return_reason=self.return_reason,
        )


class AccountGuard:
    """Enforces freeze status, lien reservations, overdraft limits, and daily caps."""

    @staticmethod
    def validate_credit(acc: BankAccount, amount_minor: int) -> None:
        if amount_minor <= 0:
            raise AccountGuardError("Credit amount must be positive.")
        if acc.status in (AccountStatus.FROZEN, AccountStatus.CLOSED):
            raise AccountGuardError(f"Account '{acc.account_id}' is {acc.status.value}; credit blocked.")
        # Note: DEBIT_FROZEN intentionally permits incoming credits (e.g., payroll/refunds).

    @staticmethod
    def validate_debit(acc: BankAccount, amount_minor: int) -> None:
        if amount_minor <= 0:
            raise AccountGuardError("Debit amount must be positive.")
        if acc.status != AccountStatus.ACTIVE:
            raise AccountGuardError(f"Account '{acc.account_id}' is {acc.status.value}; debit blocked.")
        if acc.account_class == AccountClass.CUSTOMER:
            if amount_minor > acc.spendable_minor:
                raise AccountGuardError(
                    f"Insufficient spendable funds on '{acc.account_id}': "
                    f"need {amount_minor}, spendable={acc.spendable_minor} "
                    f"(bal={acc.balance_minor}, lien={acc.lien_minor}, od={acc.overdraft_limit_minor})"
                )
            if acc.daily_debit_used_minor + amount_minor > acc.daily_debit_limit_minor:
                raise AccountGuardError(
                    f"Daily debit limit exceeded on '{acc.account_id}': "
                    f"{acc.daily_debit_used_minor + amount_minor} > {acc.daily_debit_limit_minor}"
                )


# ---------------------------------------------------------------------------
# 4. Cryptographic Tamper-Evident Audit Log
# ---------------------------------------------------------------------------


@dataclass
class AuditEntry:
    seq_num: int
    journal_id: str
    actor_id: str
    role: str
    postings_digest: str
    masked_metadata: Dict[str, Any]
    timestamp_ns: int
    prev_hash: str
    entry_hash: str
    hmac_sig: str


class CryptographicAuditLog:
    """Append-only SHA-256 hash chain + HMAC-SHA256 tamper-evident audit log."""

    GENESIS_HASH = "0" * 64

    def __init__(self, hmac_secret: bytes) -> None:
        self._secret = hmac_secret
        self._entries: List[AuditEntry] = []

    @staticmethod
    def _compute_entry_hash(
        prev_hash: str,
        seq_num: int,
        journal_id: str,
        actor_id: str,
        role: str,
        postings_digest: str,
        masked_metadata: Dict[str, Any],
        timestamp_ns: int,
    ) -> str:
        payload = json.dumps(
            {
                "prev": prev_hash,
                "seq": seq_num,
                "jrn": journal_id,
                "actor": actor_id,
                "role": role,
                "postings": postings_digest,
                "meta": masked_metadata,
                "ts": timestamp_ns,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def _sign_hmac(self, entry_hash: str) -> str:
        return hmac.new(self._secret, entry_hash.encode("utf-8"), hashlib.sha256).hexdigest()

    def append_unsafe(
        self,
        journal: JournalEntry,
        actor_role: Role,
        masked_metadata: Dict[str, Any],
    ) -> AuditEntry:
        seq = len(self._entries) + 1
        prev_hash = self._entries[-1].entry_hash if self._entries else self.GENESIS_HASH
        postings_raw = json.dumps(
            [(p.account_id, p.direction, p.amount_minor, p.balance_after_minor) for p in journal.postings],
            separators=(",", ":"),
        )
        postings_digest = hashlib.sha256(postings_raw.encode("utf-8")).hexdigest()
        ts_ns = time.time_ns()

        entry_hash = self._compute_entry_hash(
            prev_hash, seq, journal.journal_id, journal.actor_id,
            actor_role.value, postings_digest, masked_metadata, ts_ns
        )
        sig = self._sign_hmac(entry_hash)
        entry = AuditEntry(
            seq_num=seq,
            journal_id=journal.journal_id,
            actor_id=journal.actor_id,
            role=actor_role.value,
            postings_digest=postings_digest,
            masked_metadata=masked_metadata,
            timestamp_ns=ts_ns,
            prev_hash=prev_hash,
            entry_hash=entry_hash,
            hmac_sig=sig,
        )
        self._entries.append(entry)
        return entry

    def verify_chain(self) -> bool:
        expected_prev = self.GENESIS_HASH
        for idx, e in enumerate(self._entries):
            if e.seq_num != idx + 1:
                raise AuditTamperError(f"Sequence gap at index {idx}: seq={e.seq_num}")
            if e.prev_hash != expected_prev:
                raise AuditTamperError(f"Broken prev_hash link at seq={e.seq_num}")
            recomputed = self._compute_entry_hash(
                e.prev_hash, e.seq_num, e.journal_id, e.actor_id,
                e.role, e.postings_digest, e.masked_metadata, e.timestamp_ns
            )
            if not hmac.compare_digest(recomputed, e.entry_hash):
                raise AuditTamperError(f"Hash mismatch at seq={e.seq_num}")
            expected_sig = self._sign_hmac(e.entry_hash)
            if not hmac.compare_digest(expected_sig, e.hmac_sig):
                raise AuditTamperError(f"HMAC signature mismatch at seq={e.seq_num}")
            expected_prev = e.entry_hash
        return True

    def entries(self) -> List[AuditEntry]:
        return list(self._entries)


# ---------------------------------------------------------------------------
# 5. Hot GL Aggregator & SSI Transaction Manager
# ---------------------------------------------------------------------------


class HotGlAggregator:
    """Partitions hot General Ledger accounts across K sub-GLs to eliminate lock contention."""

    def __init__(self) -> None:
        self._gl_shards: Dict[str, int] = {}

    def register_hot_gl(self, base_gl_id: str, num_shards: int) -> List[str]:
        if num_shards < 2:
            raise ValueError("Hot GL must have >= 2 shards.")
        self._gl_shards[base_gl_id] = num_shards
        return [f"{base_gl_id}#sub_{i}" for i in range(num_shards)]

    def master_id(self, base_gl_id: str) -> str:
        return f"{base_gl_id}#master"

    def sub_ids(self, base_gl_id: str) -> List[str]:
        n = self._gl_shards.get(base_gl_id)
        if n is None:
            return [base_gl_id]
        return [f"{base_gl_id}#sub_{i}" for i in range(n)]

    def is_hot_gl(self, base_gl_id: str) -> bool:
        return base_gl_id in self._gl_shards

    def resolve_gl_target(self, account_id: str, seed: str) -> str:
        n = self._gl_shards.get(account_id)
        if n is None:
            return account_id
        idx = int.from_bytes(hashlib.sha256(seed.encode("utf-8")).digest()[:4], "big") % n
        return f"{account_id}#sub_{idx}"


class SsiSession:
    """Tracks snapshot reads & pending writes to validate Serializable Snapshot Isolation."""

    def __init__(self, store_getter: Callable[[str], BankAccount]) -> None:
        self._getter = store_getter
        self.read_versions: Dict[str, int] = {}
        self.working_copy: Dict[str, BankAccount] = {}
        self.written_ids: Set[str] = set()

    def read(self, account_id: str) -> BankAccount:
        if account_id in self.working_copy:
            return self.working_copy[account_id]
        snap = self._getter(account_id)
        self.read_versions[account_id] = snap.version
        self.working_copy[account_id] = snap
        return snap

    def mark_written(self, account_id: str) -> None:
        self.written_ids.add(account_id)


class SsiTransactionManager:
    """Executes multi-account transactions with SSI read-set + write-set validation."""

    def __init__(self) -> None:
        self._commit_lock = threading.RLock()
        self._accounts: Dict[str, BankAccount] = {}

    def insert_account(self, acc: BankAccount) -> None:
        with self._commit_lock:
            if acc.account_id in self._accounts:
                raise BankingError(f"Account '{acc.account_id}' already exists.")
            self._accounts[acc.account_id] = acc.clone()

    def snapshot_read(self, account_id: str) -> BankAccount:
        with self._commit_lock:
            acc = self._accounts.get(account_id)
            if acc is None:
                raise BankingError(f"Account '{account_id}' not found.")
            return acc.clone()

    def run_serializable(
        self,
        fn: Callable[[SsiSession], T],
        max_retries: int = 12,
    ) -> T:
        last_err: Optional[SerializationConflictError] = None
        for attempt in range(max_retries):
            session = SsiSession(self.snapshot_read)
            result = fn(session)
            try:
                with self._commit_lock:
                    # Validate EVERY read account's version (detects write-skew rw-cycles!)
                    for acc_id, seen_ver in session.read_versions.items():
                        current = self._accounts.get(acc_id)
                        if current is None or current.version != seen_ver:
                            raise SerializationConflictError(
                                f"SSI conflict on '{acc_id}': snapshot v{seen_ver} vs current v{current.version if current else -1}"
                            )
                    # Commit written accounts atomically
                    for acc_id in session.written_ids:
                        updated = session.working_copy[acc_id].clone()
                        updated.version += 1
                        self._accounts[acc_id] = updated
                    return result
            except SerializationConflictError as err:
                last_err = err
                time.sleep(0.0005 * (1 + attempt) * random.uniform(0.5, 1.5))
        raise SerializationConflictError(f"Exceeded SSI retries ({max_retries}): {last_err}")


# ---------------------------------------------------------------------------
# 6. Core Banking Transaction Engine
# ---------------------------------------------------------------------------


class CoreBankingEngine:
    """ACID Core Banking engine integrating SSI, Guards, Audit Chain, RBAC, Clearing & Hot GL."""

    def __init__(
        self,
        trusted_mtls_peers: Optional[Set[str]] = None,
        audit_hmac_secret: bytes = b"hsm-core-banking-secret-key-2026",
    ) -> None:
        self.tx_mgr = SsiTransactionManager()
        self.access = AccessController(
            trusted_mtls_peers
            or {
                "spiffe://bank.internal/svc/channel-gw",
                "spiffe://bank.internal/svc/settlement",
                "spiffe://bank.internal/svc/compliance",
            }
        )
        self.audit = CryptographicAuditLog(audit_hmac_secret)
        self.gl_agg = HotGlAggregator()
        self._ledger_lock = threading.Lock()
        self._journals: List[JournalEntry] = []
        self._idempotency: Dict[str, JournalEntry] = {}
        self._clearings: Dict[str, ClearingInstruction] = {}

    def create_account(
        self,
        account_id: str,
        owner_id: str,
        account_class: AccountClass,
        currency: str = "USD",
        overdraft_limit_minor: int = 0,
        daily_debit_limit_minor: int = 1_000_000,
    ) -> BankAccount:
        acc = BankAccount(
            account_id=account_id,
            owner_id=owner_id,
            account_class=account_class,
            currency=currency,
            overdraft_limit_minor=overdraft_limit_minor,
            daily_debit_limit_minor=daily_debit_limit_minor,
        )
        self.tx_mgr.insert_account(acc)
        return acc

    def create_hot_gl(self, base_gl_id: str, account_class: AccountClass, num_shards: int, currency: str = "USD") -> None:
        sub_ids = self.gl_agg.register_hot_gl(base_gl_id, num_shards)
        self.create_account(self.gl_agg.master_id(base_gl_id), "BANK_GL", account_class, currency)
        for sid in sub_ids:
            self.create_account(sid, "BANK_GL", account_class, currency)

    def get_account(self, account_id: str) -> BankAccount:
        return self.tx_mgr.snapshot_read(account_id)

    def get_gl_aggregate_balance(self, base_gl_id: str) -> int:
        total = self.tx_mgr.snapshot_read(self.gl_agg.master_id(base_gl_id)).balance_minor
        for sid in self.gl_agg.sub_ids(base_gl_id):
            total += self.tx_mgr.snapshot_read(sid).balance_minor
        return total

    def place_lien(self, ctx: AuthContext, account_id: str, lien_minor: int, reason: str) -> BankAccount:
        self.access.authorize(ctx, Permission.PLACE_LIEN)
        if lien_minor <= 0:
            raise AccountGuardError("Lien amount must be positive.")

        def _tx(sess: SsiSession) -> BankAccount:
            acc = sess.read(account_id)
            acc.lien_minor += lien_minor
            sess.mark_written(account_id)
            return acc.clone()

        return self.tx_mgr.run_serializable(_tx)

    def set_account_status(self, ctx: AuthContext, account_id: str, status: AccountStatus) -> BankAccount:
        self.access.authorize(ctx, Permission.FREEZE_ACCOUNT)

        def _tx(sess: SsiSession) -> BankAccount:
            acc = sess.read(account_id)
            acc.status = status
            sess.mark_written(account_id)
            return acc.clone()

        return self.tx_mgr.run_serializable(_tx)

    def post_journal(
        self,
        ctx: AuthContext,
        tx_type: str,
        currency: str,
        entries: Sequence[Tuple[str, int, int]],  # (account_id, direction -1/+1, amount_minor)
        idempotency_key: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> JournalEntry:
        self.access.authorize(ctx, Permission.POST_CUSTOMER_TX)
        masked_meta = self.access.sanitize_pci_metadata(metadata or {})

        with self._ledger_lock:
            if idempotency_key in self._idempotency:
                return self._idempotency[idempotency_key]

        if not entries or sum(d * a for _, d, a in entries) != 0:
            raise BankingError("Journal entry must be non-empty and balanced (SUM == 0).")

        # Resolve hot GL targets deterministically per idempotency_key
        resolved_entries = [
            (self.gl_agg.resolve_gl_target(acc_id, f"{idempotency_key}:{idx}"), direction, amt)
            for idx, (acc_id, direction, amt) in enumerate(entries)
        ]

        def _tx(sess: SsiSession) -> JournalEntry:
            postings: List[Posting] = []
            for acc_id, direction, amt in resolved_entries:
                acc = sess.read(acc_id)
                if acc.currency != currency:
                    raise BankingError(f"Currency mismatch on '{acc_id}': {acc.currency} != {currency}")
                if direction == -1:
                    AccountGuard.validate_debit(acc, amt)
                    acc.balance_minor -= amt
                    if acc.account_class == AccountClass.CUSTOMER:
                        acc.daily_debit_used_minor += amt
                elif direction == +1:
                    AccountGuard.validate_credit(acc, amt)
                    acc.balance_minor += amt
                else:
                    raise BankingError("Direction must be -1 or +1.")
                sess.mark_written(acc_id)
                postings.append(Posting(acc_id, direction, amt, acc.balance_minor))

            return JournalEntry(
                journal_id=f"jrn_{uuid.uuid4().hex[:12]}",
                idempotency_key=idempotency_key,
                tx_type=tx_type,
                currency=currency,
                actor_id=ctx.actor_id,
                postings=tuple(postings),
            )

        journal = self.tx_mgr.run_serializable(_tx)
        with self._ledger_lock:
            self._journals.append(journal)
            self._idempotency[idempotency_key] = journal
            self.audit.append_unsafe(journal, ctx.role, masked_meta)
        return journal

    def withdraw_with_linked_min_balance(
        self,
        ctx: AuthContext,
        debit_account_id: str,
        linked_account_id: str,
        counterparty_gl_id: str,
        amount_minor: int,
        min_combined_minor: int,
        idempotency_key: str,
    ) -> JournalEntry:
        """Demonstrates SSI preventing Write Skew across two linked customer accounts."""
        self.access.authorize(ctx, Permission.POST_CUSTOMER_TX)

        def _tx(sess: SsiSession) -> JournalEntry:
            debit_acc = sess.read(debit_account_id)
            linked_acc = sess.read(linked_account_id)
            gl_acc = sess.read(counterparty_gl_id)

            AccountGuard.validate_debit(debit_acc, amount_minor)
            combined_after = (debit_acc.balance_minor - amount_minor) + linked_acc.balance_minor
            if combined_after < min_combined_minor:
                raise AccountGuardError(
                    f"Linked minimum balance breached: {combined_after} < {min_combined_minor}"
                )

            debit_acc.balance_minor -= amount_minor
            debit_acc.daily_debit_used_minor += amount_minor
            gl_acc.balance_minor += amount_minor
            sess.mark_written(debit_account_id)
            sess.mark_written(counterparty_gl_id)

            return JournalEntry(
                journal_id=f"jrn_{uuid.uuid4().hex[:12]}",
                idempotency_key=idempotency_key,
                tx_type="LINKED_WITHDRAWAL",
                currency=debit_acc.currency,
                actor_id=ctx.actor_id,
                postings=(
                    Posting(debit_account_id, -1, amount_minor, debit_acc.balance_minor),
                    Posting(counterparty_gl_id, +1, amount_minor, gl_acc.balance_minor),
                ),
            )

        journal = self.tx_mgr.run_serializable(_tx)
        with self._ledger_lock:
            self._journals.append(journal)
            self._idempotency[idempotency_key] = journal
            self.audit.append_unsafe(journal, ctx.role, {"linked_check": True})
        return journal

    # --- Inter-Bank Clearing (ACH / FedNow / SWIFT) ---

    def initiate_outbound_clearing(
        self,
        ctx: AuthContext,
        account_id: str,
        suspense_gl_id: str,
        amount_minor: int,
        currency: str,
        rail: str,
        idempotency_key: str,
    ) -> ClearingInstruction:
        self.access.authorize(ctx, Permission.CLEAR_INTERBANK)
        self.post_journal(
            ctx=ctx,
            tx_type=f"CLEARING_OUT_{rail}",
            currency=currency,
            entries=[(account_id, -1, amount_minor), (suspense_gl_id, +1, amount_minor)],
            idempotency_key=idempotency_key,
            metadata={"rail": rail, "stage": "INITIATED"},
        )
        clr = ClearingInstruction(
            clearing_id=f"clr_{uuid.uuid4().hex[:10]}",
            account_id=account_id,
            rail=rail,
            currency=currency,
            amount_minor=amount_minor,
            status=ClearingStatus.CLEARING_PENDING,
            suspense_account_id=suspense_gl_id,
        )
        with self._ledger_lock:
            self._clearings[clr.clearing_id] = clr
        return clr.clone()

    def settle_clearing(
        self,
        ctx: AuthContext,
        clearing_id: str,
        nostro_gl_id: str,
    ) -> ClearingInstruction:
        self.access.authorize(ctx, Permission.CLEAR_INTERBANK)
        with self._ledger_lock:
            clr = self._clearings[clearing_id]
            if clr.status != ClearingStatus.CLEARING_PENDING:
                raise BankingError(f"Clearing '{clearing_id}' is {clr.status.value}")

        self.post_journal(
            ctx=ctx,
            tx_type=f"CLEARING_SETTLE_{clr.rail}",
            currency=clr.currency,
            entries=[(clr.suspense_account_id, -1, clr.amount_minor), (nostro_gl_id, +1, clr.amount_minor)],
            idempotency_key=f"settle_{clearing_id}",
            metadata={"clearing_id": clearing_id, "stage": "SETTLED"},
        )
        with self._ledger_lock:
            clr.status = ClearingStatus.SETTLED
            return clr.clone()

    def return_clearing(
        self,
        ctx: AuthContext,
        clearing_id: str,
        reason: str,
    ) -> ClearingInstruction:
        self.access.authorize(ctx, Permission.CLEAR_INTERBANK)
        with self._ledger_lock:
            clr = self._clearings[clearing_id]
            if clr.status != ClearingStatus.CLEARING_PENDING:
                raise BankingError(f"Clearing '{clearing_id}' is {clr.status.value}")

        self.post_journal(
            ctx=ctx,
            tx_type=f"CLEARING_RETURN_{clr.rail}",
            currency=clr.currency,
            entries=[(clr.suspense_account_id, -1, clr.amount_minor), (clr.account_id, +1, clr.amount_minor)],
            idempotency_key=f"return_{clearing_id}",
            metadata={"clearing_id": clearing_id, "reason": reason},
        )
        with self._ledger_lock:
            clr.status = ClearingStatus.RETURNED
            clr.return_reason = reason
            return clr.clone()

    def rollup_hot_gl(self, ctx: AuthContext, base_gl_id: str, currency: str = "USD") -> int:
        self.access.authorize(ctx, Permission.ROLLUP_GL)
        master = self.gl_agg.master_id(base_gl_id)
        total_rolled = 0
        for sid in self.gl_agg.sub_ids(base_gl_id):
            bal = self.tx_mgr.snapshot_read(sid).balance_minor
            if bal > 0:
                self.post_journal(
                    ctx=ctx,
                    tx_type="HOT_GL_ROLLUP",
                    currency=currency,
                    entries=[(sid, -1, bal), (master, +1, bal)],
                    idempotency_key=f"rollup_{sid}_{uuid.uuid4().hex[:8]}",
                    metadata={"base_gl": base_gl_id},
                )
                total_rolled += bal
        return total_rolled

    def verify_trial_balance_and_audit(self) -> int:
        """Proves global SUM(all postings) == 0 and cryptographic audit chain intact."""
        with self._ledger_lock:
            net = 0
            for j in self._journals:
                j_net = sum(p.direction * p.amount_minor for p in j.postings)
                assert j_net == 0, f"Unbalanced journal {j.journal_id}"
                net += j_net
            assert self.audit.verify_chain()
        return net


# ---------------------------------------------------------------------------
# 7. Comprehensive Test Suite
# ---------------------------------------------------------------------------


def run_tests() -> None:
    print("Running Banking Transaction System LLD tests...")

    teller = AuthContext("teller_01", Role.TELLER, "spiffe://bank.internal/svc/channel-gw")
    settlement = AuthContext("settle_bot", Role.SETTLEMENT_ENGINE, "spiffe://bank.internal/svc/settlement")
    compliance = AuthContext("comp_01", Role.COMPLIANCE_OFFICER, "spiffe://bank.internal/svc/compliance")
    auditor = AuthContext("aud_01", Role.AUDITOR, "spiffe://bank.internal/svc/compliance")

    bank = CoreBankingEngine()
    bank.create_account("GL_CASH", "BANK", AccountClass.ASSET)
    bank.create_account("GL_ACH_SUSPENSE", "BANK", AccountClass.SUSPENSE)
    bank.create_account("GL_NOSTRO_FED", "BANK", AccountClass.ASSET)
    bank.create_hot_gl("GL_FEE_INCOME", AccountClass.REVENUE, num_shards=8)

    bank.create_account("chk_100", "alice", AccountClass.CUSTOMER, overdraft_limit_minor=10_000, daily_debit_limit_minor=100_000)
    bank.create_account("sav_100", "alice", AccountClass.CUSTOMER, overdraft_limit_minor=0)
    bank.create_account("chk_200", "bob", AccountClass.CUSTOMER)

    # 1. Deposit, Transfer + PCI masking, Overdraft, Lien, Freeze guards
    bank.post_journal(
        teller,
        "CASH_DEPOSIT",
        "USD",
        [("GL_CASH", -1, 50_000), ("chk_100", +1, 50_000)],
        "dep_1",
        metadata={"card_pan": "4111222233334242"},
    )
    assert bank.get_account("chk_100").balance_minor == 50_000
    # Verify PAN was masked in audit log
    last_audit = bank.audit.entries()[-1]
    assert last_audit.masked_metadata["card_pan"] == "****-****-****-4242"

    # Reject raw CVV under PCI-DSS
    try:
        bank.post_journal(
            teller, "CARD_TX", "USD",
            [("chk_100", -1, 100), ("GL_CASH", +1, 100)],
            "bad_pci", metadata={"cvv": "999"},
        )
        raise AssertionError("CVV logging must be rejected")
    except SecurityViolationError:
        pass

    # Place $300 lien on Alice's $500 balance (+$100 overdraft -> spendable = 500 - 300 + 100 = $300)
    bank.place_lien(compliance, "chk_100", 30_000, "TAX_LEVY")
    assert bank.get_account("chk_100").spendable_minor == 30_000

    # Debit $350 must fail (exceeds spendable $300), debit $250 succeeds (uses overdraft!)
    try:
        bank.post_journal(teller, "WD", "USD", [("chk_100", -1, 35_000), ("GL_CASH", +1, 35_000)], "wd_fail")
        raise AssertionError("Should block debit exceeding spendable_minor")
    except AccountGuardError:
        pass

    # Debit $300 leaves balance = $200, lien = $300, od = $100 -> spendable = 0
    bank.post_journal(teller, "WD", "USD", [("chk_100", -1, 30_000), ("GL_CASH", +1, 30_000)], "wd_ok")
    assert bank.get_account("chk_100").balance_minor == 20_000
    assert bank.get_account("chk_100").spendable_minor == 0

    # DEBIT_FROZEN allows credits (salary) but blocks debits
    bank.set_account_status(compliance, "chk_200", AccountStatus.DEBIT_FROZEN)
    bank.post_journal(teller, "PAYROLL", "USD", [("GL_CASH", -1, 40_000), ("chk_200", +1, 40_000)], "pay_bob")
    assert bank.get_account("chk_200").balance_minor == 40_000
    try:
        bank.post_journal(teller, "WD", "USD", [("chk_200", -1, 100), ("GL_CASH", +1, 100)], "bob_wd")
        raise AssertionError("DEBIT_FROZEN must block debits")
    except AccountGuardError:
        pass

    # 2. RBAC & mTLS enforcement
    rogue = AuthContext("evil", Role.TELLER, "spiffe://untrusted/pod")
    try:
        bank.post_journal(rogue, "X", "USD", [("GL_CASH", -1, 100), ("chk_200", +1, 100)], "rogue_1")
        raise AssertionError("Untrusted mTLS peer must be rejected")
    except SecurityViolationError:
        pass

    try:
        bank.place_lien(teller, "chk_200", 100, "UNAUTHORIZED")
        raise AssertionError("TELLER must not place compliance liens")
    except SecurityViolationError:
        pass

    # 3. Inter-Bank Clearing: SETTLED & RETURNED
    bank.set_account_status(compliance, "chk_200", AccountStatus.ACTIVE)
    clr1 = bank.initiate_outbound_clearing(settlement, "chk_200", "GL_ACH_SUSPENSE", 15_000, "USD", "FEDNOW", "clr_k1")
    bank.settle_clearing(settlement, clr1.clearing_id, "GL_NOSTRO_FED")
    assert bank.get_account("chk_200").balance_minor == 25_000
    assert bank.get_account("GL_NOSTRO_FED").balance_minor == 15_000

    clr2 = bank.initiate_outbound_clearing(settlement, "chk_200", "GL_ACH_SUSPENSE", 5_000, "USD", "ACH", "clr_k2")
    assert bank.get_account("chk_200").balance_minor == 20_000
    bank.return_clearing(settlement, clr2.clearing_id, "R01_ACCOUNT_CLOSED_EXTERNAL")
    assert bank.get_account("chk_200").balance_minor == 25_000
    assert bank.get_account("GL_ACH_SUSPENSE").balance_minor == 0

    # 4. SSI Write-Skew Prevention Test: two concurrent withdrawals on linked accounts
    ssi_bank = CoreBankingEngine()
    ssi_bank.create_account("GL_OUT", "BANK", AccountClass.ASSET)
    ssi_bank.create_account("joint_chk", "family", AccountClass.CUSTOMER)
    ssi_bank.create_account("joint_sav", "family", AccountClass.CUSTOMER)
    ssi_bank.post_journal(teller, "SEED1", "USD", [("GL_OUT", -1, 60_000), ("joint_chk", +1, 60_000)], "s1")
    ssi_bank.post_journal(teller, "SEED2", "USD", [("GL_OUT", -1, 60_000), ("joint_sav", +1, 60_000)], "s2")
    # Combined = $1,200; rule: combined must remain >= $1,000.
    # Two concurrent $200 withdrawals from DISJOINT accounts -> only ONE may succeed!
    ssi_wins = 0
    ssi_blocked = 0
    ssi_lock = threading.Lock()
    barrier = threading.Barrier(2)

    def write_skew_worker(debit_id: str, linked_id: str, key: str) -> None:
        nonlocal ssi_wins, ssi_blocked
        barrier.wait()
        try:
            ssi_bank.withdraw_with_linked_min_balance(
                teller, debit_id, linked_id, "GL_OUT", 20_000, 100_000, key
            )
            with ssi_lock:
                ssi_wins += 1
        except AccountGuardError:
            with ssi_lock:
                ssi_blocked += 1

    t1 = threading.Thread(target=write_skew_worker, args=("joint_chk", "joint_sav", "ws_1"))
    t2 = threading.Thread(target=write_skew_worker, args=("joint_sav", "joint_chk", "ws_2"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert ssi_wins == 1 and ssi_blocked == 1, f"Write skew! wins={ssi_wins}, blocked={ssi_blocked}"
    combined_bal = (
        ssi_bank.get_account("joint_chk").balance_minor
        + ssi_bank.get_account("joint_sav").balance_minor
    )
    assert combined_bal == 100_000
    assert ssi_bank.verify_trial_balance_and_audit() == 0

    # 5. Hot GL Account Sharding & Aggregation Rollup
    def fee_worker(i: int) -> None:
        bank.post_journal(
            teller,
            "WIRE_FEE",
            "USD",
            [("GL_CASH", -1, 250), ("GL_FEE_INCOME", +1, 250)],
            f"fee_tx_{i}",
        )

    fee_threads = [threading.Thread(target=fee_worker, args=(i,)) for i in range(24)]
    for t in fee_threads:
        t.start()
    for t in fee_threads:
        t.join()

    assert bank.get_gl_aggregate_balance("GL_FEE_INCOME") == 24 * 250
    rolled = bank.rollup_hot_gl(settlement, "GL_FEE_INCOME", "USD")
    assert rolled == 24 * 250
    assert bank.get_account("GL_FEE_INCOME#master").balance_minor == 24 * 250

    # 6. Global Trial Balance & Cryptographic Audit Tamper Detection
    assert bank.verify_trial_balance_and_audit() == 0
    bank.access.authorize(auditor, Permission.READ_AUDIT)

    # Simulate rogue DBA altering 1 byte in historical audit entry -> verify_chain MUST fail!
    bank.audit._entries[0].masked_metadata["tampered"] = True
    try:
        bank.audit.verify_chain()
        raise AssertionError("Tampered audit log must be detected!")
    except AuditTamperError:
        pass

    print("All Banking Transaction System LLD tests passed!")


if __name__ == "__main__":
    run_tests()
