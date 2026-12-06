"""Low-Level Design (LLD) reference implementation for a Webhook Delivery System.

Covers the core architectural pillars using Python stdlib only:
1. Idempotent Event Ingestion (`IdempotencyStore`):
   - Deduplicates producer retries by `(tenant_id, idempotency_key)` with TTL + exact store.
2. Subscription Registry & Dual-Secret Rotation (`SubscriptionRegistry`):
   - Event-type wildcard/exact matching (`invoice.paid`, `invoice.*`, `*`).
   - Zero-downtime secret rotation keeping old + new secrets active during a grace window.
3. Security & Integrity (`SSRFValidator`, `HmacSigner`):
   - Dial-time SSRF protection blocking loopback, RFC1918, link-local/metadata, CGNAT,
     IPv6 private/ULA, and DNS-rebinding resolutions.
   - Stripe-style `t=<ts>,v1=<sig>` HMAC-SHA256 dual-signing + constant-time verification
     with replay-window enforcement.
4. Slow-Endpoint Isolation (`IsolatedDispatcher`, `CircuitBreaker`, `ConcurrencyLimiter`):
   - Per-endpoint virtual queues scheduled via fair round-robin + per-endpoint bulkhead
     concurrency caps + per-endpoint circuit breaker (`CLOSED -> OPEN -> HALF_OPEN`).
   - Proves a dead/slow endpoint cannot block or starve healthy endpoints.
5. Retry Policies, DLQ & Replay (`RetryScheduler`, `DeadLetterQueue`):
   - Exponential Backoff + Full Jitter (`uniform(0, min(cap, base * 2^attempt))`),
     `Retry-After` honoring on `429`, terminal `4xx` fast-fail to DLQ, and replay.
"""

from __future__ import annotations

import hashlib
import heapq
import hmac
import ipaddress
import json
import random
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Deque, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlparse


# ---------------------------------------------------------------------------
# 1. Domain Models
# ---------------------------------------------------------------------------


class DeliveryStatus(Enum):
    PENDING = "PENDING"
    SUCCEEDED = "SUCCEEDED"
    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    DEAD_LETTERED = "DEAD_LETTERED"


class BreakerState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass(frozen=True)
class SigningSecret:
    secret_id: str
    secret_value: str
    created_at: float
    expires_at: Optional[float] = None  # None => active primary secret

    def is_active(self, now: float) -> bool:
        return self.expires_at is None or now <= self.expires_at


@dataclass
class Subscription:
    subscription_id: str
    tenant_id: str
    endpoint_url: str
    event_types: Set[str]
    secrets: List[SigningSecret]
    max_inflight: int = 5
    enabled: bool = True

    def matches_event(self, event_type: str) -> bool:
        if not self.enabled:
            return False
        for pattern in self.event_types:
            if pattern == "*" or pattern == event_type:
                return True
            if pattern.endswith(".*"):
                prefix = pattern[:-1]  # keep trailing dot, e.g. "invoice."
                if event_type.startswith(prefix):
                    return True
        return False

    def active_secrets(self, now: float) -> List[SigningSecret]:
        return [s for s in self.secrets if s.is_active(now)]


@dataclass(frozen=True)
class WebhookEvent:
    event_id: str
    tenant_id: str
    event_type: str
    payload: Dict[str, object]
    created_at: float
    ordering_key: Optional[str] = None


@dataclass
class DeliveryTask:
    delivery_id: str
    event: WebhookEvent
    subscription_id: str
    endpoint_url: str
    attempt: int = 1
    max_attempts: int = 5
    next_run_at: float = 0.0
    status: DeliveryStatus = DeliveryStatus.PENDING
    last_http_status: int = 0
    last_error: str = ""


@dataclass(frozen=True)
class HttpDeliveryResponse:
    status_code: int
    body: str = ""
    headers: Dict[str, str] = field(default_factory=dict)
    error: Optional[str] = None  # e.g., "timeout", "connection_reset"


@dataclass(frozen=True)
class IngestResult:
    event_id: str
    deduplicated: bool
    enqueued_deliveries: int


# ---------------------------------------------------------------------------
# 2. Idempotent Ingestion Deduplicator
# ---------------------------------------------------------------------------


class IdempotencyStore:
    """Thread-safe deduplication store keyed by (tenant_id, idempotency_key)."""

    def __init__(self, ttl_sec: float = 86400.0, clock_fn: Callable[[], float] = time.time):
        self._ttl_sec = ttl_sec
        self._clock = clock_fn
        self._lock = threading.Lock()
        self._records: Dict[Tuple[str, str], Tuple[str, float]] = {}

    def check_or_register(
        self, tenant_id: str, idempotency_key: str, candidate_event_id: str
    ) -> Tuple[bool, str]:
        """Return (is_duplicate, canonical_event_id)."""
        now = self._clock()
        key = (tenant_id, idempotency_key)
        with self._lock:
            existing = self._records.get(key)
            if existing is not None:
                ev_id, expires_at = existing
                if now <= expires_at:
                    return True, ev_id
            self._records[key] = (candidate_event_id, now + self._ttl_sec)
            return False, candidate_event_id


# ---------------------------------------------------------------------------
# 3. Subscription Registry & Dual-Secret Rotation
# ---------------------------------------------------------------------------


class SubscriptionRegistry:
    """Stores tenant subscriptions with event-type matching & dual-secret rotation."""

    def __init__(self, clock_fn: Callable[[], float] = time.time):
        self._clock = clock_fn
        self._lock = threading.Lock()
        self._subs: Dict[str, Subscription] = {}
        self._by_tenant: Dict[str, List[str]] = {}

    def register(self, sub: Subscription) -> None:
        with self._lock:
            self._subs[sub.subscription_id] = sub
            self._by_tenant.setdefault(sub.tenant_id, [])
            if sub.subscription_id not in self._by_tenant[sub.tenant_id]:
                self._by_tenant[sub.tenant_id].append(sub.subscription_id)

    def get(self, subscription_id: str) -> Optional[Subscription]:
        with self._lock:
            return self._subs.get(subscription_id)

    def match(self, tenant_id: str, event_type: str) -> List[Subscription]:
        with self._lock:
            sub_ids = list(self._by_tenant.get(tenant_id, []))
            return [
                self._subs[sid]
                for sid in sub_ids
                if sid in self._subs and self._subs[sid].matches_event(event_type)
            ]

    def rotate_secret(
        self, subscription_id: str, new_secret_value: str, grace_window_sec: float = 86400.0
    ) -> SigningSecret:
        """Promote a new primary secret while keeping current secret(s) valid during grace."""
        now = self._clock()
        with self._lock:
            sub = self._subs.get(subscription_id)
            if sub is None:
                raise KeyError(f"Unknown subscription: {subscription_id}")

            updated: List[SigningSecret] = []
            for s in sub.secrets:
                if s.is_active(now):
                    exp = s.expires_at if s.expires_at is not None else (now + grace_window_sec)
                    updated.append(
                        SigningSecret(
                            secret_id=s.secret_id,
                            secret_value=s.secret_value,
                            created_at=s.created_at,
                            expires_at=min(exp, now + grace_window_sec),
                        )
                    )
            new_sec = SigningSecret(
                secret_id=f"sec_{uuid.uuid4().hex[:8]}",
                secret_value=new_secret_value,
                created_at=now,
                expires_at=None,
            )
            updated.insert(0, new_sec)
            sub.secrets = updated
            return new_sec


# ---------------------------------------------------------------------------
# 4. SSRF Validator (Blocks Private CIDRs & DNS Rebinding)
# ---------------------------------------------------------------------------


class SSRFError(Exception):
    pass


class SSRFValidator:
    """Validates outbound webhook URLs & resolved IPs at dial time."""

    _BLOCKED_NETWORKS = (
        ipaddress.ip_network("0.0.0.0/8"),
        ipaddress.ip_network("10.0.0.0/8"),
        ipaddress.ip_network("100.64.0.0/10"),      # CGNAT
        ipaddress.ip_network("127.0.0.0/8"),        # Loopback
        ipaddress.ip_network("169.254.0.0/16"),     # Link-local & Cloud Metadata
        ipaddress.ip_network("172.16.0.0/12"),      # RFC1918
        ipaddress.ip_network("192.168.0.0/16"),     # RFC1918
        ipaddress.ip_network("224.0.0.0/4"),        # Multicast
        ipaddress.ip_network("240.0.0.0/4"),        # Reserved
        ipaddress.ip_network("::1/128"),            # IPv6 loopback
        ipaddress.ip_network("fc00::/7"),           # IPv6 ULA
        ipaddress.ip_network("fe80::/10"),          # IPv6 link-local
        ipaddress.ip_network("::/128"),             # Unspecified
    )

    def __init__(
        self,
        dns_resolver: Optional[Callable[[str], List[str]]] = None,
        allow_http: bool = False,
    ):
        self._dns_resolver = dns_resolver
        self._allow_http = allow_http

    @classmethod
    def is_blocked_ip(cls, ip_str: str) -> bool:
        addr = ipaddress.ip_address(ip_str)
        if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
            addr = addr.ipv4_mapped
        if addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_multicast or addr.is_reserved or addr.is_unspecified:
            return True
        return any(addr in net for net in cls._BLOCKED_NETWORKS)

    def validate_and_resolve(self, url: str) -> List[str]:
        parsed = urlparse(url)
        allowed_schemes = {"https", "http"} if self._allow_http else {"https"}
        if parsed.scheme.lower() not in allowed_schemes:
            raise SSRFError(f"Disallowed URL scheme: {parsed.scheme}")
        if not parsed.hostname:
            raise SSRFError("URL missing hostname")

        host = parsed.hostname.strip("[]")
        # Direct IP literal check
        try:
            ipaddress.ip_address(host)
            if self.is_blocked_ip(host):
                raise SSRFError(f"Blocked destination IP: {host}")
            return [host]
        except ValueError:
            pass

        if self._dns_resolver is None:
            raise SSRFError(f"No DNS resolver configured to resolve {host}")

        resolved_ips = self._dns_resolver(host)
        if not resolved_ips:
            raise SSRFError(f"DNS resolution returned no IPs for {host}")

        for ip_str in resolved_ips:
            if self.is_blocked_ip(ip_str):
                raise SSRFError(f"DNS rebinding / blocked resolved IP {ip_str} for {host}")
        return resolved_ips


# ---------------------------------------------------------------------------
# 5. HMAC-SHA256 Signer & Verifier (`t=<ts>,v1=<sig>`)
# ---------------------------------------------------------------------------


class HmacSigner:
    """Signs & verifies webhook payloads with timestamp replay protection + dual secrets."""

    @staticmethod
    def _compute_sig(secret: str, timestamp: int, payload_bytes: bytes) -> str:
        signed = f"{timestamp}.".encode("utf-8") + payload_bytes
        return hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()

    @classmethod
    def sign(cls, secrets: Sequence[SigningSecret], timestamp: int, payload_bytes: bytes) -> str:
        if not secrets:
            raise ValueError("At least one active secret is required for signing")
        parts = [f"t={timestamp}"]
        for sec in secrets:
            sig = cls._compute_sig(sec.secret_value, timestamp, payload_bytes)
            parts.append(f"v1={sig}")
        return ",".join(parts)

    @classmethod
    def verify(
        cls,
        candidate_secrets: Sequence[str],
        signature_header: str,
        payload_bytes: bytes,
        now_ts: int,
        tolerance_sec: int = 300,
    ) -> bool:
        timestamp: Optional[int] = None
        v1_sigs: List[str] = []
        for item in signature_header.split(","):
            item = item.strip()
            if "=" not in item:
                continue
            k, v = item.split("=", 1)
            if k == "t":
                try:
                    timestamp = int(v)
                except ValueError:
                    return False
            elif k == "v1":
                v1_sigs.append(v)

        if timestamp is None or not v1_sigs:
            return False
        if abs(now_ts - timestamp) > tolerance_sec:
            return False

        for secret in candidate_secrets:
            expected = cls._compute_sig(secret, timestamp, payload_bytes)
            for provided in v1_sigs:
                if hmac.compare_digest(expected, provided):
                    return True
        return False


# ---------------------------------------------------------------------------
# 6. Per-Endpoint Circuit Breaker & Concurrency Limiter (Bulkhead)
# ---------------------------------------------------------------------------


class EndpointCircuitBreaker:
    def __init__(
        self,
        failure_threshold: int = 5,
        cooldown_sec: float = 30.0,
        clock_fn: Callable[[], float] = time.time,
    ):
        self._failure_threshold = failure_threshold
        self._cooldown_sec = cooldown_sec
        self._clock = clock_fn
        self._lock = threading.Lock()
        self.state = BreakerState.CLOSED
        self._consecutive_failures = 0
        self._opened_at = 0.0
        self._half_open_probe_in_flight = False

    def allow_request(self) -> bool:
        now = self._clock()
        with self._lock:
            if self.state == BreakerState.CLOSED:
                return True
            if self.state == BreakerState.OPEN:
                if now - self._opened_at >= self._cooldown_sec:
                    self.state = BreakerState.HALF_OPEN
                    self._half_open_probe_in_flight = True
                    return True
                return False
            # HALF_OPEN: permit only 1 probe at a time
            if not self._half_open_probe_in_flight:
                self._half_open_probe_in_flight = True
                return True
            return False

    def record_success(self) -> None:
        with self._lock:
            self.state = BreakerState.CLOSED
            self._consecutive_failures = 0
            self._half_open_probe_in_flight = False

    def record_failure(self) -> None:
        now = self._clock()
        with self._lock:
            self._half_open_probe_in_flight = False
            self._consecutive_failures += 1
            if self.state == BreakerState.HALF_OPEN or self._consecutive_failures >= self._failure_threshold:
                self.state = BreakerState.OPEN
                self._opened_at = now


class ConcurrencyLimiter:
    """Non-blocking per-endpoint bulkhead preventing one slow endpoint from hogging workers."""

    def __init__(self, max_inflight: int):
        self._max_inflight = max_inflight
        self._inflight = 0
        self._lock = threading.Lock()

    def try_acquire(self) -> bool:
        with self._lock:
            if self._inflight >= self._max_inflight:
                return False
            self._inflight += 1
            return True

    def release(self) -> None:
        with self._lock:
            self._inflight = max(0, self._inflight - 1)

    @property
    def inflight(self) -> int:
        with self._lock:
            return self._inflight


# ---------------------------------------------------------------------------
# 7. Exponential Backoff + Full Jitter Retry Scheduler & DLQ
# ---------------------------------------------------------------------------


class RetryScheduler:
    """Min-heap delay queue with Exponential Backoff + Full Jitter."""

    def __init__(
        self,
        base_delay_sec: float = 2.0,
        max_delay_sec: float = 3600.0,
        clock_fn: Callable[[], float] = time.time,
        rng: Optional[random.Random] = None,
    ):
        self._base_delay_sec = base_delay_sec
        self._max_delay_sec = max_delay_sec
        self._clock = clock_fn
        self._rng = rng or random.Random(42)
        self._lock = threading.Lock()
        self._heap: List[Tuple[float, int, DeliveryTask]] = []
        self._seq = 0

    def compute_backoff_delay(self, attempt_num: int, retry_after_sec: Optional[float] = None) -> float:
        cap = min(self._max_delay_sec, self._base_delay_sec * (2 ** max(0, attempt_num - 1)))
        jittered = self._rng.uniform(0.0, cap)
        if retry_after_sec is not None:
            return min(self._max_delay_sec, max(jittered, retry_after_sec))
        return jittered

    def schedule(self, task: DeliveryTask, retry_after_sec: Optional[float] = None) -> float:
        now = self._clock()
        delay = self.compute_backoff_delay(task.attempt, retry_after_sec=retry_after_sec)
        task.attempt += 1
        task.next_run_at = now + delay
        task.status = DeliveryStatus.RETRY_SCHEDULED
        with self._lock:
            self._seq += 1
            heapq.heappush(self._heap, (task.next_run_at, self._seq, task))
        return delay

    def pop_due(self) -> List[DeliveryTask]:
        now = self._clock()
        due: List[DeliveryTask] = []
        with self._lock:
            while self._heap and self._heap[0][0] <= now:
                _, _, task = heapq.heappop(self._heap)
                due.append(task)
        return due

    def pending_count(self) -> int:
        with self._lock:
            return len(self._heap)


class DeadLetterQueue:
    """Stores exhausted or terminal failures and supports controlled replay."""

    def __init__(self):
        self._lock = threading.Lock()
        self._items: Dict[str, DeliveryTask] = {}

    def push(self, task: DeliveryTask, reason: str) -> None:
        task.status = DeliveryStatus.DEAD_LETTERED
        task.last_error = reason
        with self._lock:
            self._items[task.delivery_id] = task

    def list_by_subscription(self, subscription_id: str) -> List[DeliveryTask]:
        with self._lock:
            return [t for t in self._items.values() if t.subscription_id == subscription_id]

    def replay(self, subscription_id: str, limit: int = 100) -> List[DeliveryTask]:
        replayed: List[DeliveryTask] = []
        with self._lock:
            matching_ids = [
                did
                for did, t in self._items.items()
                if t.subscription_id == subscription_id
            ][:limit]
            for did in matching_ids:
                task = self._items.pop(did)
                task.attempt = 1
                task.status = DeliveryStatus.PENDING
                task.last_error = ""
                replayed.append(task)
        return replayed

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)


# ---------------------------------------------------------------------------
# 8. Isolated Virtual-Queue Dispatcher & Webhook Service
# ---------------------------------------------------------------------------


HttpTransportFn = Callable[[str, List[str], Dict[str, str], bytes], HttpDeliveryResponse]


class IsolatedDispatcher:
    """Per-endpoint virtual queues + fair round-robin + bulkhead + circuit breaker."""

    def __init__(
        self,
        registry: SubscriptionRegistry,
        ssrf_validator: SSRFValidator,
        transport_fn: HttpTransportFn,
        retry_scheduler: RetryScheduler,
        dlq: DeadLetterQueue,
        breaker_threshold: int = 3,
        breaker_cooldown_sec: float = 30.0,
        clock_fn: Callable[[], float] = time.time,
    ):
        self._registry = registry
        self._ssrf = ssrf_validator
        self._transport = transport_fn
        self._retry = retry_scheduler
        self._dlq = dlq
        self._breaker_threshold = breaker_threshold
        self._breaker_cooldown_sec = breaker_cooldown_sec
        self._clock = clock_fn

        self._lock = threading.Lock()
        self._queues: Dict[str, Deque[DeliveryTask]] = {}
        self._active_subs: Deque[str] = deque()
        self._breakers: Dict[str, EndpointCircuitBreaker] = {}
        self._limiters: Dict[str, ConcurrencyLimiter] = {}
        self.succeeded_deliveries: List[DeliveryTask] = []

    def enqueue(self, task: DeliveryTask) -> None:
        with self._lock:
            q = self._queues.get(task.subscription_id)
            if q is None:
                q = deque()
                self._queues[task.subscription_id] = q
            was_empty = len(q) == 0
            q.append(task)
            if was_empty and task.subscription_id not in self._active_subs:
                self._active_subs.append(task.subscription_id)

    def _get_breaker(self, sub_id: str) -> EndpointCircuitBreaker:
        with self._lock:
            b = self._breakers.get(sub_id)
            if b is None:
                b = EndpointCircuitBreaker(
                    failure_threshold=self._breaker_threshold,
                    cooldown_sec=self._breaker_cooldown_sec,
                    clock_fn=self._clock,
                )
                self._breakers[sub_id] = b
            return b

    def _get_limiter(self, sub: Subscription) -> ConcurrencyLimiter:
        with self._lock:
            lim = self._limiters.get(sub.subscription_id)
            if lim is None:
                lim = ConcurrencyLimiter(sub.max_inflight)
                self._limiters[sub.subscription_id] = lim
            return lim

    def breaker_state(self, sub_id: str) -> BreakerState:
        return self._get_breaker(sub_id).state

    def step_once(self) -> Optional[DeliveryTask]:
        """Pop 1 task fairly across active endpoint queues (DRR / Round-Robin) and dispatch."""
        # First promote due retries
        for due_task in self._retry.pop_due():
            self.enqueue(due_task)

        sub_id: Optional[str] = None
        task: Optional[DeliveryTask] = None
        with self._lock:
            rotations = len(self._active_subs)
            for _ in range(rotations):
                candidate = self._active_subs.popleft()
                q = self._queues.get(candidate)
                if not q:
                    continue
                sub = self._registry.get(candidate)
                if sub is None:
                    q.clear()
                    continue
                lim = self._limiters.setdefault(candidate, ConcurrencyLimiter(sub.max_inflight))
                if not lim.try_acquire():
                    # Endpoint at bulkhead cap -> rotate to back, don't block others!
                    self._active_subs.append(candidate)
                    continue
                sub_id = candidate
                task = q.popleft()
                if q:
                    self._active_subs.append(candidate)
                break

        if task is None or sub_id is None:
            return None

        sub = self._registry.get(sub_id)
        lim = self._get_limiter(sub)  # type: ignore[arg-type]
        try:
            self._deliver_task(sub, task)  # type: ignore[arg-type]
        finally:
            lim.release()
        return task

    def drain_ready(self, max_steps: int = 1000) -> int:
        processed = 0
        while processed < max_steps:
            if self.step_once() is None:
                break
            processed += 1
        return processed

    def _deliver_task(self, sub: Subscription, task: DeliveryTask) -> None:
        breaker = self._get_breaker(sub.subscription_id)
        if not breaker.allow_request():
            # Circuit OPEN -> fast-fail to retry/DLQ without burning a network socket!
            self._handle_retry_or_dlq(task, status_code=0, reason="circuit_open", retry_after=None)
            return

        # 1. Dial-time SSRF validation & DNS resolution
        try:
            resolved_ips = self._ssrf.validate_and_resolve(sub.endpoint_url)
        except SSRFError as exc:
            self._dlq.push(task, f"ssrf_blocked: {exc}")
            return

        # 2. Build payload & dual-sign HMAC header
        now_ts = int(self._clock())
        payload_bytes = json.dumps(
            {
                "event_id": task.event.event_id,
                "delivery_id": task.delivery_id,
                "event_type": task.event.event_type,
                "created_at": task.event.created_at,
                "data": task.event.payload,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")

        active_secrets = sub.active_secrets(float(now_ts))
        sig_header = HmacSigner.sign(active_secrets, now_ts, payload_bytes)
        headers = {
            "Content-Type": "application/json",
            "X-Webhook-Id": task.delivery_id,
            "X-Event-Id": task.event.event_id,
            "X-Webhook-Signature": sig_header,
        }

        # 3. Execute HTTP delivery to validated IP(s)
        resp = self._transport(sub.endpoint_url, resolved_ips, headers, payload_bytes)
        task.last_http_status = resp.status_code

        if 200 <= resp.status_code < 300:
            task.status = DeliveryStatus.SUCCEEDED
            breaker.record_success()
            with self._lock:
                self.succeeded_deliveries.append(task)
            return

        if resp.error is None and 400 <= resp.status_code < 500 and resp.status_code not in (408, 429):
            # Terminal 4xx (e.g., 400, 404, 410) -> do not retry
            self._dlq.push(task, f"terminal_http_{resp.status_code}")
            return

        # Transient error (5xx, 408, 429, timeout/network)
        breaker.record_failure()
        retry_after: Optional[float] = None
        if resp.status_code == 429 and "Retry-After" in resp.headers:
            try:
                retry_after = float(resp.headers["Retry-After"])
            except ValueError:
                retry_after = None

        reason = resp.error or f"http_{resp.status_code}"
        self._handle_retry_or_dlq(task, resp.status_code, reason, retry_after)

    def _handle_retry_or_dlq(
        self, task: DeliveryTask, status_code: int, reason: str, retry_after: Optional[float]
    ) -> None:
        task.last_http_status = status_code
        task.last_error = reason
        if task.attempt >= task.max_attempts:
            self._dlq.push(task, f"max_attempts_exhausted ({reason})")
        else:
            self._retry.schedule(task, retry_after_sec=retry_after)


class WebhookService:
    """High-level coordinator uniting ingestion deduplication, routing, and dispatch."""

    def __init__(
        self,
        dedup_store: IdempotencyStore,
        registry: SubscriptionRegistry,
        dispatcher: IsolatedDispatcher,
        clock_fn: Callable[[], float] = time.time,
    ):
        self._dedup = dedup_store
        self._registry = registry
        self._dispatcher = dispatcher
        self._clock = clock_fn

    def ingest_event(
        self,
        tenant_id: str,
        event_type: str,
        payload: Dict[str, object],
        idempotency_key: str,
        max_attempts: int = 4,
    ) -> IngestResult:
        candidate_id = f"evt_{uuid.uuid4().hex[:12]}"
        is_dup, canonical_id = self._dedup.check_or_register(tenant_id, idempotency_key, candidate_id)
        if is_dup:
            return IngestResult(event_id=canonical_id, deduplicated=True, enqueued_deliveries=0)

        event = WebhookEvent(
            event_id=canonical_id,
            tenant_id=tenant_id,
            event_type=event_type,
            payload=payload,
            created_at=self._clock(),
        )
        subs = self._registry.match(tenant_id, event_type)
        for sub in subs:
            delivery_id = hashlib.sha256(
                f"{event.event_id}:{sub.subscription_id}".encode("utf-8")
            ).hexdigest()[:24]
            self._dispatcher.enqueue(
                DeliveryTask(
                    delivery_id=f"del_{delivery_id}",
                    event=event,
                    subscription_id=sub.subscription_id,
                    endpoint_url=sub.endpoint_url,
                    max_attempts=max_attempts,
                )
            )
        return IngestResult(event_id=canonical_id, deduplicated=False, enqueued_deliveries=len(subs))


# ---------------------------------------------------------------------------
# 9. Runnable Self-Tests
# ---------------------------------------------------------------------------


def run_tests() -> None:
    now = [1_700_000_000.0]

    def clock() -> float:
        return now[0]

    # 1. SSRF Defense tests (private CIDRs, metadata IP, IPv6 loopback, DNS rebinding)
    dns_map: Dict[str, List[str]] = {
        "healthy.partner.com": ["93.184.216.34"],
        "dead.partner.com": ["93.184.216.35"],
        "rebind.attacker.com": ["93.184.216.36"],
    }
    ssrf = SSRFValidator(dns_resolver=lambda h: dns_map.get(h, []))

    assert ssrf.validate_and_resolve("https://healthy.partner.com/hook") == ["93.184.216.34"]
    for bad_url in [
        "http://healthy.partner.com/hook",            # HTTP scheme blocked
        "https://169.254.169.254/latest/meta-data/",  # Cloud metadata blocked
        "https://10.0.0.5/internal",                  # RFC1918 blocked
        "https://127.0.0.1/admin",                    # Loopback blocked
        "https://[::1]/admin",                        # IPv6 loopback blocked
    ]:
        try:
            ssrf.validate_and_resolve(bad_url)
            raise AssertionError(f"Expected SSRFError for {bad_url}")
        except SSRFError:
            pass

    # Simulate DNS rebinding: attacker's domain flips to 127.0.0.1 at delivery time
    dns_map["rebind.attacker.com"] = ["127.0.0.1"]
    try:
        ssrf.validate_and_resolve("https://rebind.attacker.com/hook")
        raise AssertionError("Expected SSRFError on DNS rebinding to 127.0.0.1")
    except SSRFError:
        pass

    # 2. Subscription matching + Dual-Secret HMAC Rotation + Replay Window
    registry = SubscriptionRegistry(clock_fn=clock)
    sub_healthy = Subscription(
        subscription_id="sub_healthy",
        tenant_id="t1",
        endpoint_url="https://healthy.partner.com/hook",
        event_types={"invoice.*"},
        secrets=[SigningSecret("s1", "old_secret_123", created_at=clock())],
        max_inflight=5,
    )
    sub_dead = Subscription(
        subscription_id="sub_dead",
        tenant_id="t1",
        endpoint_url="https://dead.partner.com/hook",
        event_types={"invoice.paid"},
        secrets=[SigningSecret("s2", "dead_secret_456", created_at=clock())],
        max_inflight=1,
    )
    registry.register(sub_healthy)
    registry.register(sub_dead)

    # Rotate secret for sub_healthy with 1h grace window
    registry.rotate_secret("sub_healthy", "new_secret_789", grace_window_sec=3600.0)
    active = sub_healthy.active_secrets(clock())
    assert len(active) == 2

    sample_body = b'{"hello":"world"}'
    sig_hdr = HmacSigner.sign(active, int(clock()), sample_body)
    assert sig_hdr.count("v1=") == 2
    # Both old & new consumer servers verify successfully during grace window
    assert HmacSigner.verify(["old_secret_123"], sig_hdr, sample_body, int(clock()))
    assert HmacSigner.verify(["new_secret_789"], sig_hdr, sample_body, int(clock()))
    # Replay attack > 300s later fails
    assert not HmacSigner.verify(["new_secret_789"], sig_hdr, sample_body, int(clock()) + 400)

    # After grace window expires, old secret is no longer emitted
    now[0] += 3700.0
    assert len(sub_healthy.active_secrets(clock())) == 1
    assert sub_healthy.active_secrets(clock())[0].secret_value == "new_secret_789"

    # 3. End-to-End Idempotent Ingestion + Isolation + Circuit Breaker + Retry + DLQ Replay
    delivered_to_healthy: List[Tuple[str, Dict[str, str], bytes]] = []
    dead_attempts = [0]
    dead_mode = ["down"]  # "down" -> 503, "up" -> 200

    def mock_transport(url: str, ips: List[str], headers: Dict[str, str], body: bytes) -> HttpDeliveryResponse:
        if "healthy.partner.com" in url:
            delivered_to_healthy.append((url, headers, body))
            return HttpDeliveryResponse(200, "ok")
        if "dead.partner.com" in url:
            dead_attempts[0] += 1
            if dead_mode[0] == "down":
                return HttpDeliveryResponse(503, "unavailable")
            return HttpDeliveryResponse(200, "recovered")
        return HttpDeliveryResponse(404, "not found")

    retry_sched = RetryScheduler(base_delay_sec=2.0, max_delay_sec=60.0, clock_fn=clock, rng=random.Random(7))
    dlq = DeadLetterQueue()
    dispatcher = IsolatedDispatcher(
        registry=registry,
        ssrf_validator=ssrf,
        transport_fn=mock_transport,
        retry_scheduler=retry_sched,
        dlq=dlq,
        breaker_threshold=2,
        breaker_cooldown_sec=30.0,
        clock_fn=clock,
    )
    service = WebhookService(IdempotencyStore(clock_fn=clock), registry, dispatcher, clock_fn=clock)

    # Ingest same event twice with identical Idempotency-Key -> deduplicated!
    r1 = service.ingest_event("t1", "invoice.paid", {"amount": 4900}, idempotency_key="idem-inv-1", max_attempts=3)
    r2 = service.ingest_event("t1", "invoice.paid", {"amount": 4900}, idempotency_key="idem-inv-1", max_attempts=3)
    assert r1.deduplicated is False and r1.enqueued_deliveries == 2
    assert r2.deduplicated is True and r2.event_id == r1.event_id

    # Ingest 2 more events -> dead endpoint will fail & trip circuit breaker, healthy must succeed immediately
    service.ingest_event("t1", "invoice.paid", {"amount": 1000}, idempotency_key="idem-inv-2", max_attempts=3)
    service.ingest_event("t1", "invoice.paid", {"amount": 2000}, idempotency_key="idem-inv-3", max_attempts=3)

    dispatcher.drain_ready()
    # All 3 healthy deliveries succeeded immediately with valid signatures despite dead endpoint failing!
    assert len(delivered_to_healthy) == 3
    for _, hdrs, body in delivered_to_healthy:
        assert HmacSigner.verify(["new_secret_789"], hdrs["X-Webhook-Signature"], body, int(clock()))

    # Dead endpoint failed 2 times -> breaker OPEN -> 3rd task skipped network call!
    assert dispatcher.breaker_state("sub_dead") == BreakerState.OPEN
    assert dead_attempts[0] == 2

    # Advance clock past backoff & cooldown to exhaust retries -> tasks land in DLQ
    for _ in range(5):
        now[0] += 35.0
        dispatcher.drain_ready()

    assert len(dlq) == 3
    assert len(dlq.list_by_subscription("sub_dead")) == 3

    # Endpoint recovers -> Replay DLQ tasks -> all 3 succeed and breaker closes!
    dead_mode[0] = "up"
    now[0] += 35.0
    replayed = dlq.replay("sub_dead", limit=10)
    assert len(replayed) == 3
    for t in replayed:
        dispatcher.enqueue(t)
    dispatcher.drain_ready()

    assert len(dlq) == 0
    assert dispatcher.breaker_state("sub_dead") == BreakerState.CLOSED
    assert len(dispatcher.succeeded_deliveries) == 6  # 3 healthy + 3 replayed dead

    # 4. Terminal 4xx (e.g. 404) goes straight to DLQ without retrying
    sub_404 = Subscription(
        subscription_id="sub_404",
        tenant_id="t2",
        endpoint_url="https://healthy.partner.com/missing",
        event_types={"order.created"},
        secrets=[SigningSecret("s3", "sec_404", created_at=clock())],
    )
    # Override transport to return 404 for /missing
    dispatcher._transport = (  # noqa: SLF001
        lambda u, ips, h, b: HttpDeliveryResponse(404, "gone")
        if "/missing" in u
        else mock_transport(u, ips, h, b)
    )
    registry.register(sub_404)
    service.ingest_event("t2", "order.created", {"id": "ord_1"}, idempotency_key="idem-ord-1", max_attempts=5)
    dispatcher.drain_ready()
    assert len(dlq.list_by_subscription("sub_404")) == 1
    assert retry_sched.pending_count() == 0

    print(
        "All Webhook Delivery System LLD tests passed "
        "(Idempotent Ingestion, Dual-Secret HMAC + Replay Guard, SSRF + DNS Rebinding Block, "
        "Slow-Endpoint Isolation, Circuit Breaker, Jittered Retry & DLQ Replay)."
    )


if __name__ == "__main__":
    run_tests()
