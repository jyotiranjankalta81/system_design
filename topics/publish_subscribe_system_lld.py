"""Low-Level Design (LLD) reference implementation for a Distributed Publish-Subscribe System.

Covers Google Cloud Pub/Sub / Pulsar / SNS+SQS interview depth:
1. Shared-Log 1-to-N Fan-Out (No Payload Duplication):
   - `Topic` + `TopicPartitionLog`: messages are stored once per partition under a
     per-partition `RLock`; subscriptions track lightweight cursors/windows.
2. Per-Subscription State & Competing Consumers:
   - `SlidingAckWindow`: `acked_below_cursor`, `out_of_order_acked` set, `in_flight`
     leases with attempt-fenced `ack_id`, exponential backoff `retry_heap`, and
     bounded unacked flow-control window.
3. Attribute Content Filtering:
   - `FilterExpression` AST + recursive-descent `parse_filter()` supporting `=`, `!=`,
     `>=`, `<=`, `>`, `<`, `PREFIX`, `IN`, `HAS()`, `AND`, `OR`, `NOT`. Non-matching
     messages are auto-acknowledged so cursors advance cleanly.
4. Ordering Keys (Per-Key FIFO Without Global Head-of-Line Blocking):
   - `OrderingKeyHashRouter` maps identical `ordering_key` values to the same partition.
   - `OrderingKeyScheduler` enforces <= 1 in-flight message per key (even across retries)
     while unrelated keys dispatch concurrently.
5. Failure Handling & Replay:
   - Exponential backoff retries on `nack()` or lease timeout.
   - Automatic `DeadLetterPolicy` routing to a Dead-Letter Topic after max attempts.
   - `create_snapshot()` and `seek()` (by timestamp or snapshot) for replay.
6. Push Delivery & Slow-Subscriber Isolation:
   - `PushDispatcher` with per-subscription `CircuitBreaker` (`CLOSED`/`OPEN`/`HALF_OPEN`)
     and `AIMDConcurrencyController` so failing webhooks never starve healthy subs.
"""

from __future__ import annotations

import bisect
import hashlib
import heapq
import random
import re
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Deque, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Exceptions, Enums & Core Models
# ---------------------------------------------------------------------------

class PubSubError(Exception):
    """Base exception for Pub/Sub broker operations."""


class TopicAlreadyExistsError(PubSubError):
    pass


class TopicNotFoundError(PubSubError):
    pass


class SubscriptionAlreadyExistsError(PubSubError):
    pass


class SubscriptionNotFoundError(PubSubError):
    pass


class SnapshotNotFoundError(PubSubError):
    pass


class FilterSyntaxError(PubSubError):
    pass


class StaleAckError(PubSubError):
    """Raised when an ACK/NACK references an expired lease or wrong attempt."""


class DeliveryMode(Enum):
    PULL = "PULL"
    PUSH = "PUSH"


class BreakerState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass(frozen=True)
class Message:
    """Immutable published message stored once in a TopicPartitionLog."""
    message_id: str
    topic: str
    partition_id: int
    offset: int
    data: bytes
    attributes: Dict[str, str]
    ordering_key: Optional[str]
    publish_time: float


@dataclass(frozen=True)
class PublishRequestItem:
    """Client-supplied message before broker assigns partition, offset, and ID."""
    data: bytes
    attributes: Dict[str, str] = field(default_factory=dict)
    ordering_key: Optional[str] = None


@dataclass(frozen=True)
class ReceivedMessage:
    """Message envelope delivered to a pull or push subscriber."""
    ack_id: str
    message: Message
    delivery_attempt: int


@dataclass(frozen=True)
class RetryPolicy:
    min_backoff_s: float = 0.5
    max_backoff_s: float = 60.0
    jitter_ratio: float = 0.1  # +/- 10% jitter

    def compute_delay(self, attempt: int, rng: Optional[random.Random] = None) -> float:
        base = min(self.max_backoff_s, self.min_backoff_s * (2 ** max(0, attempt - 1)))
        if self.jitter_ratio <= 0:
            return base
        r = rng or random
        factor = 1.0 + r.uniform(-self.jitter_ratio, self.jitter_ratio)
        return max(0.0, base * factor)


@dataclass(frozen=True)
class DeadLetterPolicy:
    dead_letter_topic: str
    max_delivery_attempts: int = 5


@dataclass(frozen=True)
class FlowControlConfig:
    max_outstanding_messages: int = 1000
    max_outstanding_bytes: int = 10 * 1024 * 1024  # 10 MB
    max_unacked_window_per_partition: int = 10000


@dataclass(frozen=True)
class PushConfig:
    endpoint_id: str
    initial_concurrency: int = 4
    min_concurrency: int = 1
    max_concurrency: int = 32
    failure_threshold: int = 3
    reset_timeout_s: float = 10.0


@dataclass(frozen=True)
class SubscriptionConfig:
    name: str
    topic: str
    delivery_mode: DeliveryMode = DeliveryMode.PULL
    filter_expr: str = ""
    ack_deadline_s: float = 10.0
    enable_message_ordering: bool = False
    retain_acked_messages: bool = False
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    dead_letter_policy: Optional[DeadLetterPolicy] = None
    flow_control: FlowControlConfig = field(default_factory=FlowControlConfig)
    push_config: Optional[PushConfig] = None


@dataclass(frozen=True)
class SubscriptionSnapshot:
    name: str
    subscription: str
    topic: str
    created_at: float
    partition_cursors: Dict[int, Tuple[int, Set[int]]]


# ---------------------------------------------------------------------------
# 2. Attribute Filter Expression AST & Safe Parser (Interpreter Pattern)
# ---------------------------------------------------------------------------

class FilterExpression(ABC):
    """Predicate evaluated against a Message's attributes."""

    @abstractmethod
    def matches(self, msg: Message) -> bool:
        raise NotImplementedError


class MatchAllFilter(FilterExpression):
    def matches(self, msg: Message) -> bool:
        return True


class HasAttrFilter(FilterExpression):
    def __init__(self, key: str) -> None:
        self.key = key

    def matches(self, msg: Message) -> bool:
        return self.key in msg.attributes


class EqFilter(FilterExpression):
    def __init__(self, key: str, value: str, negate: bool = False) -> None:
        self.key = key
        self.value = value
        self.negate = negate

    def matches(self, msg: Message) -> bool:
        present = msg.attributes.get(self.key) == self.value
        return (not present) if self.negate else present


class PrefixFilter(FilterExpression):
    def __init__(self, key: str, prefix: str) -> None:
        self.key = key
        self.prefix = prefix

    def matches(self, msg: Message) -> bool:
        val = msg.attributes.get(self.key)
        return val is not None and val.startswith(self.prefix)


class InFilter(FilterExpression):
    def __init__(self, key: str, values: Set[str]) -> None:
        self.key = key
        self.values = frozenset(values)

    def matches(self, msg: Message) -> bool:
        return msg.attributes.get(self.key) in self.values


class NumericCmpFilter(FilterExpression):
    def __init__(self, key: str, op: str, threshold: float) -> None:
        self.key = key
        self.op = op
        self.threshold = threshold

    def matches(self, msg: Message) -> bool:
        raw = msg.attributes.get(self.key)
        if raw is None:
            return False
        try:
            num = float(raw)
        except ValueError:
            return False
        if self.op == ">":
            return num > self.threshold
        if self.op == ">=":
            return num >= self.threshold
        if self.op == "<":
            return num < self.threshold
        if self.op == "<=":
            return num <= self.threshold
        return num == self.threshold


class NotFilter(FilterExpression):
    def __init__(self, inner: FilterExpression) -> None:
        self.inner = inner

    def matches(self, msg: Message) -> bool:
        return not self.inner.matches(msg)


class AndFilter(FilterExpression):
    def __init__(self, left: FilterExpression, right: FilterExpression) -> None:
        self.left = left
        self.right = right

    def matches(self, msg: Message) -> bool:
        return self.left.matches(msg) and self.right.matches(msg)


class OrFilter(FilterExpression):
    def __init__(self, left: FilterExpression, right: FilterExpression) -> None:
        self.left = left
        self.right = right

    def matches(self, msg: Message) -> bool:
        return self.left.matches(msg) or self.right.matches(msg)


_TOKEN_SPEC = [
    ("LPAREN", r"\("),
    ("RPAREN", r"\)"),
    ("LBRACK", r"\["),
    ("RBRACK", r"\]"),
    ("COMMA", r","),
    ("OP", r"!=|>=|<=|=|>|<"),
    ("STRING", r'"([^"\\]|\\.)*"|\'([^\'\\]|\\.)*\''),
    ("NUMBER", r"-?\d+(\.\d+)?"),
    ("IDENT", r"[A-Za-z_][A-Za-z0-9_.\-]*"),
    ("SKIP", r"[ \t\r\n]+"),
]
_TOKEN_RE = re.compile("|".join(f"(?P<{name}>{pat})" for name, pat in _TOKEN_SPEC))


def _tokenize_filter(expr: str) -> List[Tuple[str, str]]:
    tokens: List[Tuple[str, str]] = []
    pos = 0
    while pos < len(expr):
        m = _TOKEN_RE.match(expr, pos)
        if not m:
            raise FilterSyntaxError(f"Unexpected token at position {pos} in '{expr}'")
        kind = m.lastgroup
        val = m.group()
        pos = m.end()
        if kind == "SKIP":
            continue
        if kind == "IDENT":
            upper = val.upper()
            if upper in {"AND", "OR", "NOT", "IN", "HAS", "PREFIX"}:
                tokens.append((upper, upper))
                continue
        tokens.append((kind, val))
    return tokens


class _FilterParser:
    """Recursive-descent parser: or_expr -> and_expr -> not_expr -> primary."""

    def __init__(self, tokens: List[Tuple[str, str]]) -> None:
        self.tokens = tokens
        self.idx = 0

    def _peek(self) -> Optional[Tuple[str, str]]:
        return self.tokens[self.idx] if self.idx < len(self.tokens) else None

    def _consume(self, expected_kind: Optional[str] = None) -> Tuple[str, str]:
        tok = self._peek()
        if tok is None:
            raise FilterSyntaxError("Unexpected end of filter expression")
        if expected_kind and tok[0] != expected_kind:
            raise FilterSyntaxError(f"Expected {expected_kind}, got {tok[0]} ({tok[1]})")
        self.idx += 1
        return tok

    @staticmethod
    def _strip_attr_prefix(key: str) -> str:
        return key[len("attributes."):] if key.startswith("attributes.") else key

    @staticmethod
    def _unquote(s: str) -> str:
        return s[1:-1]

    def parse(self) -> FilterExpression:
        if not self.tokens:
            return MatchAllFilter()
        node = self._parse_or()
        if self._peek() is not None:
            raise FilterSyntaxError(f"Unexpected trailing token: {self._peek()}")
        return node

    def _parse_or(self) -> FilterExpression:
        node = self._parse_and()
        while self._peek() and self._peek()[0] == "OR":
            self._consume("OR")
            node = OrFilter(node, self._parse_and())
        return node

    def _parse_and(self) -> FilterExpression:
        node = self._parse_not()
        while self._peek() and self._peek()[0] == "AND":
            self._consume("AND")
            node = AndFilter(node, self._parse_not())
        return node

    def _parse_not(self) -> FilterExpression:
        if self._peek() and self._peek()[0] == "NOT":
            self._consume("NOT")
            return NotFilter(self._parse_not())
        return self._parse_primary()

    def _parse_primary(self) -> FilterExpression:
        tok = self._peek()
        if tok is None:
            raise FilterSyntaxError("Expected expression, found EOF")
        if tok[0] == "LPAREN":
            self._consume("LPAREN")
            expr = self._parse_or()
            self._consume("RPAREN")
            return expr
        if tok[0] == "HAS":
            self._consume("HAS")
            self._consume("LPAREN")
            key_tok = self._consume("IDENT")
            self._consume("RPAREN")
            return HasAttrFilter(self._strip_attr_prefix(key_tok[1]))
        if tok[0] == "PREFIX":
            self._consume("PREFIX")
            self._consume("LPAREN")
            key_tok = self._consume("IDENT")
            self._consume("COMMA")
            val_tok = self._consume("STRING")
            self._consume("RPAREN")
            return PrefixFilter(self._strip_attr_prefix(key_tok[1]), self._unquote(val_tok[1]))

        key_tok = self._consume("IDENT")
        key = self._strip_attr_prefix(key_tok[1])
        nxt = self._peek()
        if nxt is None:
            raise FilterSyntaxError(f"Missing operator after '{key}'")

        if nxt[0] == "IN":
            self._consume("IN")
            self._consume("LBRACK")
            vals: Set[str] = set()
            while True:
                item = self._consume()
                if item[0] == "STRING":
                    vals.add(self._unquote(item[1]))
                elif item[0] == "NUMBER":
                    vals.add(item[1])
                else:
                    raise FilterSyntaxError(f"Invalid IN element: {item}")
                if self._peek() and self._peek()[0] == "COMMA":
                    self._consume("COMMA")
                    continue
                break
            self._consume("RBRACK")
            return InFilter(key, vals)

        op_tok = self._consume("OP")
        op = op_tok[1]
        val_tok = self._consume()
        if val_tok[0] == "STRING":
            if op not in {"=", "!="}:
                raise FilterSyntaxError(f"Operator '{op}' unsupported for string literal")
            return EqFilter(key, self._unquote(val_tok[1]), negate=(op == "!="))
        if val_tok[0] == "NUMBER":
            if op == "!=":
                return NotFilter(NumericCmpFilter(key, "=", float(val_tok[1])))
            return NumericCmpFilter(key, op, float(val_tok[1]))
        raise FilterSyntaxError(f"Expected literal value, got {val_tok}")


def parse_filter(expr: str) -> FilterExpression:
    if not expr or not expr.strip():
        return MatchAllFilter()
    return _FilterParser(_tokenize_filter(expr)).parse()


# ---------------------------------------------------------------------------
# 3. Topic Storage Engine (Shared Partitioned Log — 1x Write, N Reads)
# ---------------------------------------------------------------------------

class PartitionRouter(ABC):
    """Strategy Pattern for mapping a message to a topic partition."""

    @abstractmethod
    def select_partition(self, ordering_key: Optional[str], num_partitions: int) -> int:
        raise NotImplementedError


class OrderingKeyHashRouter(PartitionRouter):
    """Consistent MD5 hash on ordering_key; round-robin when ordering_key is None."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rr_counter = 0

    def select_partition(self, ordering_key: Optional[str], num_partitions: int) -> int:
        if ordering_key:
            digest = hashlib.md5(ordering_key.encode("utf-8")).digest()
            return int.from_bytes(digest[:4], "big") % num_partitions
        with self._lock:
            p = self._rr_counter % num_partitions
            self._rr_counter += 1
            return p


class TopicPartitionLog:
    """Thread-safe append-only log for one partition of a Topic."""

    def __init__(self, topic: str, partition_id: int) -> None:
        self.topic = topic
        self.partition_id = partition_id
        self._lock = threading.RLock()
        self._records: List[Message] = []
        self._timestamps: List[float] = []  # Parallel array for binary-search seek()

    def append(
        self,
        data: bytes,
        attributes: Dict[str, str],
        ordering_key: Optional[str],
        publish_time: float,
    ) -> Message:
        with self._lock:
            offset = len(self._records)
            msg = Message(
                message_id=f"{self.topic}:{self.partition_id}:{offset}",
                topic=self.topic,
                partition_id=self.partition_id,
                offset=offset,
                data=data,
                attributes=dict(attributes),
                ordering_key=ordering_key,
                publish_time=publish_time,
            )
            self._records.append(msg)
            self._timestamps.append(publish_time)
            return msg

    def high_watermark(self) -> int:
        with self._lock:
            return len(self._records)

    def read(self, offset: int) -> Optional[Message]:
        with self._lock:
            if 0 <= offset < len(self._records):
                return self._records[offset]
            return None

    def read_range(self, start_offset: int, max_count: int) -> List[Message]:
        with self._lock:
            end = min(len(self._records), start_offset + max_count)
            if start_offset >= end:
                return []
            return list(self._records[start_offset:end])

    def find_offset_for_timestamp(self, target_ts: float) -> int:
        with self._lock:
            return bisect.bisect_left(self._timestamps, target_ts)


class Topic:
    """Owns N partitions and notifies attached subscriptions on new appends."""

    def __init__(
        self,
        name: str,
        num_partitions: int = 4,
        router: Optional[PartitionRouter] = None,
    ) -> None:
        self.name = name
        self.num_partitions = num_partitions
        self.router = router or OrderingKeyHashRouter()
        self.partitions = [TopicPartitionLog(name, i) for i in range(num_partitions)]
        self._subs_lock = threading.RLock()
        self._subscriptions: Dict[str, "Subscription"] = {}

    def attach_subscription(self, sub: "Subscription") -> None:
        with self._subs_lock:
            self._subscriptions[sub.config.name] = sub

    def detach_subscription(self, sub_name: str) -> None:
        with self._subs_lock:
            self._subscriptions.pop(sub_name, None)

    def list_subscriptions(self) -> List["Subscription"]:
        with self._subs_lock:
            return list(self._subscriptions.values())

    def publish(self, items: List[PublishRequestItem], now: float) -> List[Message]:
        published: List[Message] = []
        touched_partitions: Set[int] = set()
        for item in items:
            pid = self.router.select_partition(item.ordering_key, self.num_partitions)
            msg = self.partitions[pid].append(
                data=item.data,
                attributes=item.attributes,
                ordering_key=item.ordering_key,
                publish_time=now,
            )
            published.append(msg)
            touched_partitions.add(pid)

        # Lightweight fan-out notification: no payload copy!
        for sub in self.list_subscriptions():
            sub.on_topic_appended(touched_partitions)
        return published


# ---------------------------------------------------------------------------
# 4. Per-Subscription State: SlidingAckWindow & OrderingKeyScheduler
# ---------------------------------------------------------------------------

@dataclass
class MessageLease:
    ack_id: str
    partition_id: int
    offset: int
    attempt: int
    deadline: float
    byte_size: int
    ordering_key: Optional[str]


class OrderingKeyScheduler:
    """Ensures <= 1 in-flight message per ordering_key within a subscription.

    Unrelated ordering keys dispatch in parallel with zero head-of-line blocking.
    """

    def __init__(self) -> None:
        self._active_key: Dict[str, Tuple[int, int]] = {}  # key -> (pid, offset)
        self._waiting: Dict[str, Deque[Tuple[int, int, int]]] = defaultdict(deque)

    def can_dispatch(self, ordering_key: Optional[str], pid: int, offset: int) -> bool:
        if not ordering_key:
            return True
        active = self._active_key.get(ordering_key)
        # Allow if key is idle, OR if this exact (pid, offset) is retrying while holding the gate
        return active is None or active == (pid, offset)

    def mark_active(self, ordering_key: Optional[str], pid: int, offset: int) -> None:
        if ordering_key:
            self._active_key[ordering_key] = (pid, offset)

    def enqueue_waiting(self, ordering_key: str, pid: int, offset: int, attempt: int) -> None:
        self._waiting[ordering_key].append((pid, offset, attempt))

    def release_and_pop_next(
        self, ordering_key: Optional[str], pid: int, offset: int
    ) -> Optional[Tuple[int, int, int]]:
        if not ordering_key:
            return None
        if self._active_key.get(ordering_key) == (pid, offset):
            del self._active_key[ordering_key]
        q = self._waiting.get(ordering_key)
        if q:
            nxt = q.popleft()
            if not q:
                del self._waiting[ordering_key]
            return nxt
        return None

    def clear(self) -> None:
        self._active_key.clear()
        self._waiting.clear()


class PartitionCursorState:
    """Tracks out-of-order ACKs above a contiguous acked_below_cursor."""

    def __init__(self, start_offset: int = 0) -> None:
        self.next_read_offset: int = start_offset
        self.acked_below_cursor: int = start_offset
        self.out_of_order_acked: Set[int] = set()

    def mark_done(self, offset: int) -> None:
        if offset < self.acked_below_cursor:
            return
        if offset == self.acked_below_cursor:
            self.acked_below_cursor += 1
            while self.acked_below_cursor in self.out_of_order_acked:
                self.out_of_order_acked.remove(self.acked_below_cursor)
                self.acked_below_cursor += 1
        else:
            self.out_of_order_acked.add(offset)


class Subscription:
    """Independent subscriber view over a Topic with filtering, leases, ordering, and DLT."""

    def __init__(
        self,
        config: SubscriptionConfig,
        topic: Topic,
        dlt_publisher: Optional[Callable[[str, List[PublishRequestItem]], None]] = None,
        clock: Callable[[], float] = time.time,
        rng: Optional[random.Random] = None,
    ) -> None:
        self.config = config
        self.topic = topic
        self.filter_ast = parse_filter(config.filter_expr)
        self._dlt_publisher = dlt_publisher
        self._clock = clock
        self._rng = rng or random.Random(42)

        self._lock = threading.RLock()
        self._partition_state: Dict[int, PartitionCursorState] = {
            pid: PartitionCursorState(log.high_watermark())
            for pid, log in enumerate(topic.partitions)
        }
        # Ready items: (partition_id, offset, attempt)
        self._ready_queue: Deque[Tuple[int, int, int]] = deque()
        # Retry min-heap: (ready_ts, partition_id, offset, attempt)
        self._retry_heap: List[Tuple[float, int, int, int]] = []
        # Active leases indexed by (pid, offset) and ack_id
        self._in_flight: Dict[Tuple[int, int], MessageLease] = {}
        self._ack_id_map: Dict[str, Tuple[int, int, int]] = {}
        self._outstanding_bytes: int = 0
        self._ordering = OrderingKeyScheduler()

        # Metrics for observability
        self.metrics: Dict[str, int] = defaultdict(int)

    def on_topic_appended(self, touched_partitions: Set[int]) -> None:
        """Called by Topic on publish; does lightweight ingestion & filtering."""
        with self._lock:
            self._ingest_new_messages(touched_partitions)

    def _ingest_new_messages(self, partition_ids: Optional[Set[int]] = None) -> None:
        pids = partition_ids if partition_ids is not None else set(self._partition_state.keys())
        max_win = self.config.flow_control.max_unacked_window_per_partition
        for pid in sorted(pids):
            pstate = self._partition_state[pid]
            log = self.topic.partitions[pid]
            hwm = log.high_watermark()
            while pstate.next_read_offset < hwm:
                if pstate.next_read_offset - pstate.acked_below_cursor >= max_win:
                    # Flow-control backpressure: stop reading ahead into RAM
                    self.metrics["window_backpressure_hits"] += 1
                    break
                msg = log.read(pstate.next_read_offset)
                if msg is None:
                    break
                pstate.next_read_offset += 1
                if not self.filter_ast.matches(msg):
                    # Auto-ack filtered-out messages so cursor advances cleanly
                    pstate.mark_done(msg.offset)
                    self.metrics["filtered_out"] += 1
                    continue
                self._ready_queue.append((pid, msg.offset, 1))

    def _promote_due_retries(self, now: float) -> None:
        while self._retry_heap and self._retry_heap[0][0] <= now:
            _, pid, offset, attempt = heapq.heappop(self._retry_heap)
            # Retry items go to front of ready queue so ordering-key retries unblock promptly
            self._ready_queue.appendleft((pid, offset, attempt))

    def _has_flow_control_capacity(self, msg_bytes: int) -> bool:
        fc = self.config.flow_control
        if len(self._in_flight) >= fc.max_outstanding_messages:
            return False
        if self._outstanding_bytes > 0 and self._outstanding_bytes + msg_bytes > fc.max_outstanding_bytes:
            return False
        return True

    def pull(self, max_messages: int) -> List[ReceivedMessage]:
        """Pulls up to max_messages respecting filters, ordering keys, and flow control."""
        with self._lock:
            now = self._clock()
            self._ingest_new_messages()
            self._promote_due_retries(now)

            delivered: List[ReceivedMessage] = []
            deferred_non_ordered: List[Tuple[int, int, int]] = []

            while self._ready_queue and len(delivered) < max_messages:
                pid, offset, attempt = self._ready_queue.popleft()
                msg = self.topic.partitions[pid].read(offset)
                if msg is None:
                    self._partition_state[pid].mark_done(offset)
                    continue

                if not self._has_flow_control_capacity(len(msg.data)):
                    deferred_non_ordered.append((pid, offset, attempt))
                    self.metrics["flow_control_throttled"] += 1
                    break

                if self.config.enable_message_ordering and msg.ordering_key:
                    if not self._ordering.can_dispatch(msg.ordering_key, pid, offset):
                        self._ordering.enqueue_waiting(msg.ordering_key, pid, offset, attempt)
                        continue
                    self._ordering.mark_active(msg.ordering_key, pid, offset)

                ack_id = f"{self.config.name}:{pid}:{offset}:{attempt}:{uuid.uuid4().hex[:8]}"
                lease = MessageLease(
                    ack_id=ack_id,
                    partition_id=pid,
                    offset=offset,
                    attempt=attempt,
                    deadline=now + self.config.ack_deadline_s,
                    byte_size=len(msg.data),
                    ordering_key=msg.ordering_key if self.config.enable_message_ordering else None,
                )
                self._in_flight[(pid, offset)] = lease
                self._ack_id_map[ack_id] = (pid, offset, attempt)
                self._outstanding_bytes += lease.byte_size
                self.metrics["delivered"] += 1
                delivered.append(ReceivedMessage(ack_id=ack_id, message=msg, delivery_attempt=attempt))

            for item in reversed(deferred_non_ordered):
                self._ready_queue.appendleft(item)
            return delivered

    def acknowledge(self, ack_ids: List[str]) -> int:
        """Marks messages as permanently processed and advances cursor/ordering locks."""
        acked_count = 0
        with self._lock:
            for ack_id in ack_ids:
                meta = self._ack_id_map.get(ack_id)
                if meta is None:
                    raise StaleAckError(f"Unknown or stale ack_id: {ack_id}")
                pid, offset, attempt = meta
                lease = self._in_flight.get((pid, offset))
                if lease is None or lease.ack_id != ack_id or lease.attempt != attempt:
                    raise StaleAckError(f"Expired or superseded ack_id: {ack_id}")

                self._finalize_in_flight(pid, offset, lease)
                self.metrics["acked"] += 1
                acked_count += 1
        return acked_count

    def _finalize_in_flight(self, pid: int, offset: int, lease: MessageLease) -> None:
        self._in_flight.pop((pid, offset), None)
        self._ack_id_map.pop(lease.ack_id, None)
        self._outstanding_bytes = max(0, self._outstanding_bytes - lease.byte_size)
        self._partition_state[pid].mark_done(offset)

        nxt = self._ordering.release_and_pop_next(lease.ordering_key, pid, offset)
        if nxt is not None:
            self._ready_queue.appendleft(nxt)
        # Re-ingest in case window backpressure previously paused reading
        self._ingest_new_messages({pid})

    def requeue_unattempted(self, ack_ids: List[str]) -> None:
        """Returns unattempted messages back to ready queue without bumping attempt."""
        with self._lock:
            for ack_id in reversed(ack_ids):
                meta = self._ack_id_map.pop(ack_id, None)
                if meta is None:
                    continue
                pid, offset, attempt = meta
                lease = self._in_flight.pop((pid, offset), None)
                if lease is not None:
                    self._outstanding_bytes = max(0, self._outstanding_bytes - lease.byte_size)
                    self._ready_queue.appendleft((pid, offset, attempt))

    def nack(self, ack_ids: List[str]) -> None:
        """Explicitly rejects messages, triggering backoff retry or Dead-Letter Topic."""
        with self._lock:
            now = self._clock()
            for ack_id in ack_ids:
                meta = self._ack_id_map.get(ack_id)
                if meta is None:
                    raise StaleAckError(f"Unknown or stale ack_id: {ack_id}")
                pid, offset, attempt = meta
                lease = self._in_flight.get((pid, offset))
                if lease is None or lease.ack_id != ack_id:
                    raise StaleAckError(f"Expired or superseded ack_id: {ack_id}")
                self._handle_failure(lease, now, is_timeout=False)

    def modify_ack_deadline(self, ack_ids: List[str], ack_deadline_seconds: float) -> None:
        """Extends (or shortens to 0 for immediate nack) an active lease."""
        if ack_deadline_seconds <= 0:
            self.nack(ack_ids)
            return
        with self._lock:
            now = self._clock()
            for ack_id in ack_ids:
                meta = self._ack_id_map.get(ack_id)
                if meta is None:
                    raise StaleAckError(f"Unknown or stale ack_id: {ack_id}")
                pid, offset, _ = meta
                lease = self._in_flight.get((pid, offset))
                if lease is None or lease.ack_id != ack_id:
                    raise StaleAckError(f"Expired ack_id: {ack_id}")
                lease.deadline = now + ack_deadline_seconds

    def reap_expired_leases(self) -> int:
        """Scans in-flight leases for expiry and schedules retry or DLT routing."""
        with self._lock:
            now = self._clock()
            expired = [lease for lease in self._in_flight.values() if lease.deadline <= now]
            for lease in expired:
                self._handle_failure(lease, now, is_timeout=True)
            return len(expired)

    def _handle_failure(self, lease: MessageLease, now: float, is_timeout: bool) -> None:
        pid, offset = lease.partition_id, lease.offset
        self._in_flight.pop((pid, offset), None)
        self._ack_id_map.pop(lease.ack_id, None)
        self._outstanding_bytes = max(0, self._outstanding_bytes - lease.byte_size)
        self.metrics["expired" if is_timeout else "nacked"] += 1

        dlt = self.config.dead_letter_policy
        if dlt and lease.attempt >= dlt.max_delivery_attempts:
            if self._send_to_dead_letter_topic(dlt.dead_letter_topic, lease):
                # Only ACK source subscription after DLT write succeeds!
                self._partition_state[pid].mark_done(offset)
                nxt = self._ordering.release_and_pop_next(lease.ordering_key, pid, offset)
                if nxt is not None:
                    self._ready_queue.appendleft(nxt)
                self._ingest_new_messages({pid})
                self.metrics["dead_lettered"] += 1
                return

        next_attempt = lease.attempt + 1
        delay = self.config.retry_policy.compute_delay(lease.attempt, self._rng)
        heapq.heappush(self._retry_heap, (now + delay, pid, offset, next_attempt))
        self.metrics["retried"] += 1

    def _send_to_dead_letter_topic(self, dlt_topic: str, lease: MessageLease) -> bool:
        if self._dlt_publisher is None:
            return False
        msg = self.topic.partitions[lease.partition_id].read(lease.offset)
        if msg is None:
            return True
        enriched_attrs = dict(msg.attributes)
        enriched_attrs["CloudPubSubDeadLetterSourceSubscription"] = self.config.name
        enriched_attrs["CloudPubSubDeadLetterSourceTopic"] = self.topic.name
        enriched_attrs["CloudPubSubDeadLetterSourceDeliveryCount"] = str(lease.attempt)
        try:
            self._dlt_publisher(
                dlt_topic,
                [
                    PublishRequestItem(
                        data=msg.data,
                        attributes=enriched_attrs,
                        ordering_key=msg.ordering_key,
                    )
                ],
            )
            return True
        except PubSubError:
            # Never drop poison pills silently if DLT is missing/unavailable
            self.metrics["dlt_publish_failures"] += 1
            return False

    def snapshot_state(self, snapshot_name: str) -> SubscriptionSnapshot:
        with self._lock:
            cursors = {
                pid: (ps.acked_below_cursor, set(ps.out_of_order_acked))
                for pid, ps in self._partition_state.items()
            }
            return SubscriptionSnapshot(
                name=snapshot_name,
                subscription=self.config.name,
                topic=self.topic.name,
                created_at=self._clock(),
                partition_cursors=cursors,
            )

    def seek_to_timestamp(self, target_ts: float) -> None:
        with self._lock:
            self._reset_delivery_buffers()
            for pid, log in enumerate(self.topic.partitions):
                offset = log.find_offset_for_timestamp(target_ts)
                self._partition_state[pid] = PartitionCursorState(offset)
            self._ingest_new_messages()

    def seek_to_snapshot(self, snapshot: SubscriptionSnapshot) -> None:
        with self._lock:
            self._reset_delivery_buffers()
            for pid, (cursor, ooo) in snapshot.partition_cursors.items():
                ps = PartitionCursorState(cursor)
                ps.out_of_order_acked = set(ooo)
                ps.next_read_offset = cursor
                self._partition_state[pid] = ps
                # Re-enqueue any gap offsets between cursor and HWM that weren't in ooo
                hwm = self.topic.partitions[pid].high_watermark()
                while ps.next_read_offset < hwm:
                    off = ps.next_read_offset
                    ps.next_read_offset += 1
                    if off in ps.out_of_order_acked:
                        continue
                    msg = self.topic.partitions[pid].read(off)
                    if msg and self.filter_ast.matches(msg):
                        self._ready_queue.append((pid, off, 1))
                    else:
                        ps.mark_done(off)

    def _reset_delivery_buffers(self) -> None:
        self._ready_queue.clear()
        self._retry_heap.clear()
        self._in_flight.clear()
        self._ack_id_map.clear()
        self._outstanding_bytes = 0
        self._ordering.clear()

    def get_backlog_estimate(self) -> int:
        """Approximate unacknowledged messages across all partitions."""
        with self._lock:
            backlog = 0
            for pid, ps in self._partition_state.items():
                hwm = self.topic.partitions[pid].high_watermark()
                span = max(0, hwm - ps.acked_below_cursor)
                backlog += max(0, span - len(ps.out_of_order_acked))
            return backlog


# ---------------------------------------------------------------------------
# 5. Push Delivery, Slow-Subscriber Isolation & Circuit Breaker
# ---------------------------------------------------------------------------

class PushEndpoint(ABC):
    """Subscriber webhook interface."""

    @abstractmethod
    def deliver(self, message: ReceivedMessage) -> int:
        """Returns HTTP status code (e.g., 200/204 for ACK, 429/500/503 for NACK)."""
        raise NotImplementedError


class MockWebhookEndpoint(PushEndpoint):
    """Simulates a healthy, flaky, or overloaded HTTP push endpoint."""

    def __init__(self, status_fn: Callable[[ReceivedMessage], int]) -> None:
        self.status_fn = status_fn
        self.received: List[ReceivedMessage] = []

    def deliver(self, message: ReceivedMessage) -> int:
        self.received.append(message)
        return self.status_fn(message)


class CircuitBreaker:
    """Per-subscription circuit breaker isolating failing webhook endpoints."""

    def __init__(
        self,
        failure_threshold: int = 3,
        reset_timeout_s: float = 10.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.failure_threshold = failure_threshold
        self.reset_timeout_s = reset_timeout_s
        self._clock = clock
        self.state = BreakerState.CLOSED
        self._consecutive_failures = 0
        self._opened_at = 0.0

    def allow_request(self) -> bool:
        now = self._clock()
        if self.state == BreakerState.CLOSED:
            return True
        if self.state == BreakerState.OPEN:
            if now - self._opened_at >= self.reset_timeout_s:
                self.state = BreakerState.HALF_OPEN
                return True
            return False
        # HALF_OPEN allows a single probe
        return True

    def record_success(self) -> None:
        self._consecutive_failures = 0
        self.state = BreakerState.CLOSED

    def record_failure(self) -> None:
        self._consecutive_failures += 1
        if self.state == BreakerState.HALF_OPEN or self._consecutive_failures >= self.failure_threshold:
            self.state = BreakerState.OPEN
            self._opened_at = self._clock()


class AIMDConcurrencyController:
    """Adaptive concurrency control (Additive Increase, Multiplicative Decrease)."""

    def __init__(self, initial: int = 4, min_limit: int = 1, max_limit: int = 32) -> None:
        self.min_limit = min_limit
        self.max_limit = max_limit
        self.current_limit = max(min_limit, min(max_limit, initial))

    def on_success(self) -> None:
        if self.current_limit < self.max_limit:
            self.current_limit += 1

    def on_throttle_or_error(self) -> None:
        self.current_limit = max(self.min_limit, self.current_limit // 2)


class PushDispatcher:
    """Dispatches messages for PUSH subscriptions with per-sub isolation."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._endpoints: Dict[str, PushEndpoint] = {}
        self._breakers: Dict[str, CircuitBreaker] = {}
        self._aimd: Dict[str, AIMDConcurrencyController] = {}

    def register_subscription(self, sub: Subscription, endpoint: PushEndpoint) -> None:
        cfg = sub.config.push_config
        if not cfg:
            raise PubSubError(f"Subscription '{sub.config.name}' missing PushConfig")
        self._endpoints[sub.config.name] = endpoint
        self._breakers[sub.config.name] = CircuitBreaker(
            failure_threshold=cfg.failure_threshold,
            reset_timeout_s=cfg.reset_timeout_s,
            clock=self._clock,
        )
        self._aimd[sub.config.name] = AIMDConcurrencyController(
            initial=cfg.initial_concurrency,
            min_limit=cfg.min_concurrency,
            max_limit=cfg.max_concurrency,
        )

    def unregister_subscription(self, sub_name: str) -> None:
        self._endpoints.pop(sub_name, None)
        self._breakers.pop(sub_name, None)
        self._aimd.pop(sub_name, None)

    def dispatch_once(self, sub: Subscription) -> Tuple[int, int]:
        """Attempts one dispatch cycle for a PUSH subscription. Returns (acked, failed)."""
        name = sub.config.name
        endpoint = self._endpoints.get(name)
        breaker = self._breakers.get(name)
        aimd = self._aimd.get(name)
        if not endpoint or not breaker or not aimd:
            return (0, 0)

        if not breaker.allow_request():
            sub.metrics["push_breaker_skipped"] += 1
            return (0, 0)

        batch_limit = 1 if breaker.state == BreakerState.HALF_OPEN else aimd.current_limit
        msgs = sub.pull(max_messages=batch_limit)
        acked = 0
        failed = 0
        for idx, rec in enumerate(msgs):
            status = endpoint.deliver(rec)
            if 200 <= status < 300:
                sub.acknowledge([rec.ack_id])
                breaker.record_success()
                aimd.on_success()
                acked += 1
            else:
                sub.nack([rec.ack_id])
                breaker.record_failure()
                aimd.on_throttle_or_error()
                failed += 1
                if breaker.state == BreakerState.OPEN:
                    # Return remaining unattempted batch items without bumping attempt
                    unattempted = [r.ack_id for r in msgs[idx + 1:]]
                    if unattempted:
                        sub.requeue_unattempted(unattempted)
                    break
        return (acked, failed)


# ---------------------------------------------------------------------------
# 6. PubSubBroker Facade (Control Plane + Data Plane)
# ---------------------------------------------------------------------------

class PubSubBroker:
    """Coordinator facade exposing Control Plane & Data Plane APIs."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._lock = threading.RLock()
        self._topics: Dict[str, Topic] = {}
        self._subscriptions: Dict[str, Subscription] = {}
        self._snapshots: Dict[str, SubscriptionSnapshot] = {}
        self.push_dispatcher = PushDispatcher(clock=clock)

    def create_topic(self, name: str, num_partitions: int = 4) -> Topic:
        with self._lock:
            if name in self._topics:
                raise TopicAlreadyExistsError(name)
            topic = Topic(name=name, num_partitions=num_partitions)
            self._topics[name] = topic
            return topic

    def delete_topic(self, name: str) -> None:
        with self._lock:
            if name not in self._topics:
                raise TopicNotFoundError(name)
            del self._topics[name]

    def create_subscription(
        self,
        config: SubscriptionConfig,
        push_endpoint: Optional[PushEndpoint] = None,
    ) -> Subscription:
        with self._lock:
            if config.name in self._subscriptions:
                raise SubscriptionAlreadyExistsError(config.name)
            topic = self._topics.get(config.topic)
            if topic is None:
                raise TopicNotFoundError(config.topic)

            sub = Subscription(
                config=config,
                topic=topic,
                dlt_publisher=self._publish_internal,
                clock=self._clock,
            )
            if config.delivery_mode == DeliveryMode.PUSH:
                if push_endpoint is None:
                    raise PubSubError("PUSH subscription requires a push_endpoint")
                self.push_dispatcher.register_subscription(sub, push_endpoint)

            self._subscriptions[config.name] = sub
            topic.attach_subscription(sub)
            return sub

    def delete_subscription(self, name: str) -> None:
        with self._lock:
            sub = self._subscriptions.pop(name, None)
            if sub is None:
                raise SubscriptionNotFoundError(name)
            sub.topic.detach_subscription(name)
            self.push_dispatcher.unregister_subscription(name)

    def _publish_internal(self, topic_name: str, items: List[PublishRequestItem]) -> List[Message]:
        with self._lock:
            topic = self._topics.get(topic_name)
            if topic is None:
                raise TopicNotFoundError(topic_name)
        return topic.publish(items, now=self._clock())

    def publish(self, topic_name: str, items: List[PublishRequestItem]) -> List[str]:
        msgs = self._publish_internal(topic_name, items)
        return [m.message_id for m in msgs]

    def pull(self, subscription_name: str, max_messages: int = 10) -> List[ReceivedMessage]:
        sub = self._get_sub(subscription_name)
        if sub.config.delivery_mode != DeliveryMode.PULL:
            raise PubSubError(f"Cannot pull from PUSH subscription '{subscription_name}'")
        return sub.pull(max_messages)

    def acknowledge(self, subscription_name: str, ack_ids: List[str]) -> int:
        return self._get_sub(subscription_name).acknowledge(ack_ids)

    def nack(self, subscription_name: str, ack_ids: List[str]) -> None:
        self._get_sub(subscription_name).nack(ack_ids)

    def modify_ack_deadline(
        self, subscription_name: str, ack_ids: List[str], ack_deadline_seconds: float
    ) -> None:
        self._get_sub(subscription_name).modify_ack_deadline(ack_ids, ack_deadline_seconds)

    def create_snapshot(self, subscription_name: str, snapshot_name: str) -> SubscriptionSnapshot:
        sub = self._get_sub(subscription_name)
        snap = sub.snapshot_state(snapshot_name)
        with self._lock:
            self._snapshots[snapshot_name] = snap
        return snap

    def seek(
        self,
        subscription_name: str,
        timestamp: Optional[float] = None,
        snapshot_name: Optional[str] = None,
    ) -> None:
        sub = self._get_sub(subscription_name)
        if snapshot_name is not None:
            snap = self._snapshots.get(snapshot_name)
            if snap is None or snap.subscription != subscription_name:
                raise SnapshotNotFoundError(snapshot_name)
            sub.seek_to_snapshot(snap)
        elif timestamp is not None:
            sub.seek_to_timestamp(timestamp)
        else:
            raise PubSubError("seek() requires timestamp or snapshot_name")

    def process_background_tick(self) -> None:
        """Runs lease reaping and push dispatch across all active subscriptions."""
        with self._lock:
            subs = list(self._subscriptions.values())
        for sub in subs:
            sub.reap_expired_leases()
            if sub.config.delivery_mode == DeliveryMode.PUSH:
                self.push_dispatcher.dispatch_once(sub)

    def _get_sub(self, name: str) -> Subscription:
        sub = self._subscriptions.get(name)
        if sub is None:
            raise SubscriptionNotFoundError(name)
        return sub


# ---------------------------------------------------------------------------
# 7. Comprehensive Verification Suite
# ---------------------------------------------------------------------------

class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _test_fanout_no_duplication() -> None:
    clock = FakeClock()
    broker = PubSubBroker(clock=clock)
    topic = broker.create_topic("orders", num_partitions=2)
    broker.create_subscription(SubscriptionConfig(name="sub-billing", topic="orders"))
    broker.create_subscription(SubscriptionConfig(name="sub-email", topic="orders"))
    broker.create_subscription(SubscriptionConfig(name="sub-analytics", topic="orders"))

    broker.publish(
        "orders",
        [
            PublishRequestItem(data=b"order-1", attributes={"env": "prod"}),
            PublishRequestItem(data=b"order-2", attributes={"env": "prod"}),
        ],
    )

    # All 3 subscriptions receive both messages independently
    b_msgs = broker.pull("sub-billing", 10)
    e_msgs = broker.pull("sub-email", 10)
    a_msgs = broker.pull("sub-analytics", 10)
    assert len(b_msgs) == 2 and len(e_msgs) == 2 and len(a_msgs) == 2

    # Same underlying Message object / payload stored once per partition
    assert sum(p.high_watermark() for p in topic.partitions) == 2
    assert b_msgs[0].message.message_id == e_msgs[0].message.message_id

    # Billing ACKs all, Analytics leaves backlog
    broker.acknowledge("sub-billing", [m.ack_id for m in b_msgs])
    assert broker._get_sub("sub-billing").get_backlog_estimate() == 0
    assert broker._get_sub("sub-analytics").get_backlog_estimate() == 2


def _test_competing_consumers_out_of_order_ack_and_lease_expiry() -> None:
    clock = FakeClock()
    broker = PubSubBroker(clock=clock)
    broker.create_topic("jobs", num_partitions=1)
    broker.create_subscription(
        SubscriptionConfig(
            name="workers",
            topic="jobs",
            ack_deadline_s=10.0,
            retry_policy=RetryPolicy(min_backoff_s=1.0, jitter_ratio=0.0),
        )
    )
    broker.publish(
        "jobs",
        [
            PublishRequestItem(data=b"job-0"),
            PublishRequestItem(data=b"job-1"),
            PublishRequestItem(data=b"job-2"),
        ],
    )

    # Worker A pulls job-0, Worker B pulls job-1 & job-2
    w_a = broker.pull("workers", 1)
    w_b = broker.pull("workers", 2)
    assert [m.message.data for m in w_a] == [b"job-0"]
    assert [m.message.data for m in w_b] == [b"job-1", b"job-2"]

    # Worker B ACKs job-1 & job-2 BEFORE job-0 is ACKed (out-of-order ACK!)
    broker.acknowledge("workers", [m.ack_id for m in w_b])
    sub = broker._get_sub("workers")
    assert sub._partition_state[0].acked_below_cursor == 0
    assert sub._partition_state[0].out_of_order_acked == {1, 2}

    # Worker A crashes -> lease expires at t + 10s
    clock.advance(11.0)
    broker.process_background_tick()

    # Old ack_id from Worker A (attempt=1) must be rejected as stale!
    try:
        broker.acknowledge("workers", [w_a[0].ack_id])
        raise AssertionError("Expected StaleAckError for expired lease")
    except StaleAckError:
        pass

    # After 1s backoff, job-0 is redelivered with delivery_attempt == 2
    clock.advance(1.5)
    redelivered = broker.pull("workers", 10)
    assert len(redelivered) == 1
    assert redelivered[0].message.data == b"job-0"
    assert redelivered[0].delivery_attempt == 2

    # Once job-0 is ACKed, acked_below_cursor leaps cleanly from 0 -> 3!
    broker.acknowledge("workers", [redelivered[0].ack_id])
    assert sub._partition_state[0].acked_below_cursor == 3
    assert sub._partition_state[0].out_of_order_acked == set()
    assert sub.get_backlog_estimate() == 0


def _test_attribute_filtering() -> None:
    clock = FakeClock()
    broker = PubSubBroker(clock=clock)
    broker.create_topic("events", num_partitions=2)
    broker.create_subscription(
        SubscriptionConfig(
            name="vip-prod",
            topic="events",
            filter_expr='attributes.env = "prod" AND (attributes.amount >= 100 OR HAS(attributes.vip))',
        )
    )
    broker.publish(
        "events",
        [
            PublishRequestItem(data=b"skip-staging", attributes={"env": "staging", "amount": "500"}),
            PublishRequestItem(data=b"match-amt", attributes={"env": "prod", "amount": "250"}),
            PublishRequestItem(data=b"skip-small", attributes={"env": "prod", "amount": "20"}),
            PublishRequestItem(data=b"match-vip", attributes={"env": "prod", "vip": "true"}),
        ],
    )
    msgs = broker.pull("vip-prod", 10)
    assert {m.message.data for m in msgs} == {b"match-amt", b"match-vip"}
    broker.acknowledge("vip-prod", [m.ack_id for m in msgs])
    sub = broker._get_sub("vip-prod")
    assert sub.metrics["filtered_out"] == 2
    assert sub.get_backlog_estimate() == 0


def _test_ordering_keys_no_global_hol_blocking() -> None:
    clock = FakeClock()
    broker = PubSubBroker(clock=clock)
    broker.create_topic("payments", num_partitions=2)
    broker.create_subscription(
        SubscriptionConfig(
            name="ledger",
            topic="payments",
            enable_message_ordering=True,
            retry_policy=RetryPolicy(min_backoff_s=1.0, jitter_ratio=0.0),
        )
    )
    broker.publish(
        "payments",
        [
            PublishRequestItem(data=b"u1-step1", ordering_key="user-1"),
            PublishRequestItem(data=b"u1-step2", ordering_key="user-1"),
            PublishRequestItem(data=b"u2-step1", ordering_key="user-2"),
        ],
    )

    # First pull must yield ONLY 1 message for user-1 (step1) + 1 message for user-2 (step1)
    batch1 = broker.pull("ledger", 10)
    payloads1 = [m.message.data for m in batch1]
    assert b"u1-step1" in payloads1
    assert b"u2-step1" in payloads1
    assert b"u1-step2" not in payloads1  # Held behind u1-step1!

    # user-2 finishes and ACKs immediately; user-1 NACKs step1
    u2_msg = next(m for m in batch1 if m.message.data == b"u2-step1")
    u1_msg = next(m for m in batch1 if m.message.data == b"u1-step1")
    broker.acknowledge("ledger", [u2_msg.ack_id])
    broker.nack("ledger", [u1_msg.ack_id])

    # Advance past retry backoff: u1-step1 retries BEFORE u1-step2!
    clock.advance(1.5)
    batch2 = broker.pull("ledger", 10)
    assert len(batch2) == 1
    assert batch2[0].message.data == b"u1-step1"
    assert batch2[0].delivery_attempt == 2

    # ACK u1-step1 -> u1-step2 unlocks immediately!
    broker.acknowledge("ledger", [batch2[0].ack_id])
    batch3 = broker.pull("ledger", 10)
    assert len(batch3) == 1
    assert batch3[0].message.data == b"u1-step2"
    broker.acknowledge("ledger", [batch3[0].ack_id])


def _test_dead_letter_topic_routing() -> None:
    clock = FakeClock()
    broker = PubSubBroker(clock=clock)
    broker.create_topic("clicks", num_partitions=1)
    broker.create_topic("clicks-dlt", num_partitions=1)

    broker.create_subscription(
        SubscriptionConfig(
            name="clicks-sub",
            topic="clicks",
            retry_policy=RetryPolicy(min_backoff_s=0.1, jitter_ratio=0.0),
            dead_letter_policy=DeadLetterPolicy(
                dead_letter_topic="clicks-dlt", max_delivery_attempts=3
            ),
        )
    )
    broker.create_subscription(SubscriptionConfig(name="dlt-monitor", topic="clicks-dlt"))

    broker.publish("clicks", [PublishRequestItem(data=b"bad-json", attributes={"src": "web"})])

    for expected_attempt in (1, 2, 3):
        clock.advance(1.0)
        pulled = broker.pull("clicks-sub", 1)
        assert len(pulled) == 1
        assert pulled[0].delivery_attempt == expected_attempt
        broker.nack("clicks-sub", [pulled[0].ack_id])

    # After 3rd failed attempt, message moved to clicks-dlt and source sub backlog is 0
    assert broker._get_sub("clicks-sub").get_backlog_estimate() == 0
    assert broker._get_sub("clicks-sub").metrics["dead_lettered"] == 1

    dlt_msgs = broker.pull("dlt-monitor", 10)
    assert len(dlt_msgs) == 1
    assert dlt_msgs[0].message.data == b"bad-json"
    assert dlt_msgs[0].message.attributes["CloudPubSubDeadLetterSourceSubscription"] == "clicks-sub"
    assert dlt_msgs[0].message.attributes["CloudPubSubDeadLetterSourceDeliveryCount"] == "3"


def _test_push_circuit_breaker_and_isolation() -> None:
    clock = FakeClock()
    broker = PubSubBroker(clock=clock)
    broker.create_topic("alerts", num_partitions=1)

    failing_endpoint = MockWebhookEndpoint(lambda _: 500)
    healthy_endpoint = MockWebhookEndpoint(lambda _: 200)

    broker.create_subscription(
        SubscriptionConfig(
            name="push-failing",
            topic="alerts",
            delivery_mode=DeliveryMode.PUSH,
            retry_policy=RetryPolicy(min_backoff_s=0.5, jitter_ratio=0.0),
            push_config=PushConfig(
                endpoint_id="bad-hook",
                initial_concurrency=4,
                failure_threshold=3,
                reset_timeout_s=10.0,
            ),
        ),
        push_endpoint=failing_endpoint,
    )
    broker.create_subscription(
        SubscriptionConfig(
            name="push-healthy",
            topic="alerts",
            delivery_mode=DeliveryMode.PUSH,
            push_config=PushConfig(endpoint_id="good-hook", initial_concurrency=4),
        ),
        push_endpoint=healthy_endpoint,
    )

    broker.publish("alerts", [PublishRequestItem(data=f"alert-{i}".encode()) for i in range(5)])

    # Tick 1: failing endpoint returns 500 x3 -> trips CircuitBreaker OPEN; healthy delivers 4 (AIMD ramps 4->8)
    broker.process_background_tick()
    assert len(healthy_endpoint.received) == 4
    assert broker.push_dispatcher._aimd["push-healthy"].current_limit == 8
    assert broker.push_dispatcher._breakers["push-failing"].state == BreakerState.OPEN

    # Tick 2 (before reset_timeout_s): breaker blocks calls to failing endpoint; healthy finishes 5th
    before_count = len(failing_endpoint.received)
    clock.advance(2.0)
    broker.process_background_tick()
    assert len(healthy_endpoint.received) == 5
    assert broker._get_sub("push-healthy").get_backlog_estimate() == 0
    assert len(failing_endpoint.received) == before_count
    assert broker._get_sub("push-failing").metrics["push_breaker_skipped"] >= 1

    # Endpoint recovers -> advance past reset_timeout_s -> HALF_OPEN probe succeeds -> CLOSED!
    failing_endpoint.status_fn = lambda _: 200
    clock.advance(10.0)
    broker.process_background_tick()
    assert broker.push_dispatcher._breakers["push-failing"].state == BreakerState.CLOSED


def _test_snapshot_and_seek_replay() -> None:
    clock = FakeClock(start=1000.0)
    broker = PubSubBroker(clock=clock)
    broker.create_topic("audit", num_partitions=1)
    broker.create_subscription(SubscriptionConfig(name="auditor", topic="audit"))

    broker.publish("audit", [PublishRequestItem(data=b"m0")])
    clock.advance(10.0)  # t = 1010
    broker.create_snapshot("auditor", "before-deploy")

    broker.publish("audit", [PublishRequestItem(data=b"m1")])
    clock.advance(10.0)  # t = 1020
    broker.publish("audit", [PublishRequestItem(data=b"m2")])

    # Consume and ACK everything (simulate buggy deployment)
    pulled = broker.pull("auditor", 10)
    assert [m.message.data for m in pulled] == [b"m0", b"m1", b"m2"]
    broker.acknowledge("auditor", [m.ack_id for m in pulled])
    assert broker._get_sub("auditor").get_backlog_estimate() == 0

    # Seek back to snapshot ("before-deploy"): replays m0, m1, m2
    broker.seek("auditor", snapshot_name="before-deploy")
    replayed = broker.pull("auditor", 10)
    assert [m.message.data for m in replayed] == [b"m0", b"m1", b"m2"]
    broker.acknowledge("auditor", [m.ack_id for m in replayed])

    # Seek by timestamp (t = 1015): replays only m2
    broker.seek("auditor", timestamp=1015.0)
    ts_replayed = broker.pull("auditor", 10)
    assert [m.message.data for m in ts_replayed] == [b"m2"]


def run_all_tests() -> None:
    tests = [
        ("1-to-N Fan-Out (No Payload Duplication)", _test_fanout_no_duplication),
        ("Competing Consumers, Out-of-Order ACKs & Lease Expiry", _test_competing_consumers_out_of_order_ack_and_lease_expiry),
        ("Attribute Content Filtering", _test_attribute_filtering),
        ("Ordering Keys Without Global HoL Blocking", _test_ordering_keys_no_global_hol_blocking),
        ("Dead-Letter Topic Routing", _test_dead_letter_topic_routing),
        ("Push Circuit Breaker & Slow-Subscriber Isolation", _test_push_circuit_breaker_and_isolation),
        ("Snapshot & Timestamp Seek Replay", _test_snapshot_and_seek_replay),
    ]
    for label, fn in tests:
        fn()
        print(f"[PASS] {label}")
    print("\nAll Publish-Subscribe LLD tests passed!")


if __name__ == "__main__":
    run_all_tests()
