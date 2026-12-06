"""Low-Level Design (LLD) reference implementation for a Real-Time Fraud Detection System
targeting a sub-50 ms hot-path SLA.

Demonstrates:
- Exact integer minor-unit arithmetic (`amount_cents`, NEVER floats for money)
- O(1) bounded-memory `SlidingWindowCounter` (bucketed ring buffer) & `TumblingWindowAggregator`
- Geo-velocity (Haversine impossible-travel km/h) + device/merchant distinct tracking
- Thread-safe `OnlineFeatureStore` producing immutable `FeatureSnapshot` records
- `RuleEngine` supporting `ACTIVE` vs `SHADOW` rules (dark-launch counterfactual evaluation)
- `MLScorer` with strict latency timeout & circuit-breaker fallback (`degraded_mode=True`)
- `ScoreFusionPolicy` mapping rules + calibrated ML score -> `ALLOW` / `CHALLENGE` / `BLOCK`
- Idempotent evaluation (`idempotency_key`) preventing retries from inflating velocity counters
- `FeedbackLoopService` joining delayed chargebacks / analyst labels onto immutable snapshots
  to compute precision, recall, and false-positive rate for active & shadow rules.
"""

from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models & Enums
# ---------------------------------------------------------------------------

class DecisionAction(str, Enum):
    ALLOW = "ALLOW"
    CHALLENGE = "CHALLENGE"
    BLOCK = "BLOCK"


class RuleMode(str, Enum):
    ACTIVE = "ACTIVE"
    SHADOW = "SHADOW"


class FraudLabel(str, Enum):
    CONFIRMED_LEGIT = "CONFIRMED_LEGIT"
    CONFIRMED_FRAUD = "CONFIRMED_FRAUD"
    CHARGEBACK_FRAUD = "CHARGEBACK_FRAUD"


@dataclass(frozen=True)
class TransactionEvent:
    idempotency_key: str
    transaction_id: str
    user_id: str
    card_hash: str
    device_id: str
    merchant_id: str
    amount_cents: int
    currency: str
    lat: float
    lon: float
    timestamp_ms: int
    is_new_device: bool = False


@dataclass(frozen=True)
class FeatureSnapshot:
    transaction_id: str
    timestamp_ms: int
    amount_cents: int
    user_tx_count_5m: int
    user_spend_cents_1h: int
    card_tx_count_5m: int
    device_distinct_users_24h: int
    user_distinct_merchants_1h: int
    geo_distance_km: float
    geo_velocity_kmh: float
    is_new_device: bool
    tumbling_1m_merchant_tx_count: int


@dataclass(frozen=True)
class RuleHit:
    rule_id: str
    mode: RuleMode
    action: DecisionAction
    priority: int
    reason: str


@dataclass(frozen=True)
class FraudDecision:
    transaction_id: str
    action: DecisionAction
    risk_score: float
    reason_codes: Tuple[str, ...]
    shadow_hits: Tuple[RuleHit, ...]
    degraded_mode: bool
    latency_ms: float
    feature_snapshot: FeatureSnapshot


# ---------------------------------------------------------------------------
# 2. Sliding & Tumbling Velocity Windows (O(1) Bounded Ring Buffer)
# ---------------------------------------------------------------------------

@dataclass
class _WindowBucket:
    bucket_id: int = -1
    count: int = 0
    sum_cents: int = 0
    distinct_keys: Set[str] = field(default_factory=set)


class SlidingWindowCounter:
    """Fixed-memory ring buffer of sub-buckets for O(1) sliding window velocity.

    Example: 1-hour window = 12 buckets x 300,000 ms (5 min each).
    """

    def __init__(self, num_buckets: int, bucket_ms: int, track_distinct: bool = False) -> None:
        if num_buckets <= 0 or bucket_ms <= 0:
            raise ValueError("num_buckets and bucket_ms must be positive")
        self.num_buckets = num_buckets
        self.bucket_ms = bucket_ms
        self.track_distinct = track_distinct
        self._ring: List[_WindowBucket] = [_WindowBucket() for _ in range(num_buckets)]
        self._lock = threading.Lock()

    def record_and_query(
        self,
        timestamp_ms: int,
        amount_cents: int,
        distinct_key: Optional[str] = None,
    ) -> Tuple[int, int, int]:
        """Atomically record event and return (count, sum_cents, distinct_count) in window."""
        cur_bucket_id = timestamp_ms // self.bucket_ms
        min_valid_bucket = cur_bucket_id - self.num_buckets + 1

        with self._lock:
            idx = cur_bucket_id % self.num_buckets
            slot = self._ring[idx]
            if slot.bucket_id != cur_bucket_id:
                # Only overwrite if slot is older than current bucket
                if slot.bucket_id < cur_bucket_id:
                    slot.bucket_id = cur_bucket_id
                    slot.count = 0
                    slot.sum_cents = 0
                    slot.distinct_keys.clear()
                # Late event belonging to an expired bucket is ignored if < min_valid_bucket
            if cur_bucket_id >= min_valid_bucket:
                if slot.bucket_id == cur_bucket_id:
                    slot.count += 1
                    slot.sum_cents += amount_cents
                    if self.track_distinct and distinct_key is not None:
                        slot.distinct_keys.add(distinct_key)

            total_count = 0
            total_sum = 0
            merged_distinct: Set[str] = set()
            for b in self._ring:
                if min_valid_bucket <= b.bucket_id <= cur_bucket_id:
                    total_count += b.count
                    total_sum += b.sum_cents
                    if self.track_distinct:
                        merged_distinct.update(b.distinct_keys)

            return total_count, total_sum, len(merged_distinct)


class TumblingWindowAggregator:
    """Fixed non-overlapping tumbling time window (e.g., 1-minute merchant burst)."""

    def __init__(self, window_ms: int) -> None:
        self.window_ms = window_ms
        self._current_bucket_id = -1
        self._count = 0
        self._sum_cents = 0
        self._lock = threading.Lock()

    def record_and_query(self, timestamp_ms: int, amount_cents: int) -> Tuple[int, int]:
        bucket_id = timestamp_ms // self.window_ms
        with self._lock:
            if bucket_id > self._current_bucket_id:
                self._current_bucket_id = bucket_id
                self._count = 1
                self._sum_cents = amount_cents
            elif bucket_id == self._current_bucket_id:
                self._count += 1
                self._sum_cents += amount_cents
            # Out-of-order event from older closed tumbling window does not mutate closed count
            return self._count, self._sum_cents


# ---------------------------------------------------------------------------
# 3. Geo-Velocity & Online Feature Store
# ---------------------------------------------------------------------------

def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


@dataclass
class _GeoState:
    lat: float
    lon: float
    timestamp_ms: int


class OnlineFeatureStore:
    """Thread-safe online feature store computing real-time velocity & geo features."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._user_5m: Dict[str, SlidingWindowCounter] = {}
        self._user_1h: Dict[str, SlidingWindowCounter] = {}
        self._card_5m: Dict[str, SlidingWindowCounter] = {}
        self._device_24h: Dict[str, SlidingWindowCounter] = {}
        self._merchant_1m: Dict[str, TumblingWindowAggregator] = {}
        self._user_last_geo: Dict[str, _GeoState] = {}

    def _get_or_create_sliding(
        self,
        store: Dict[str, SlidingWindowCounter],
        key: str,
        num_buckets: int,
        bucket_ms: int,
        track_distinct: bool = False,
    ) -> SlidingWindowCounter:
        with self._lock:
            w = store.get(key)
            if w is None:
                w = SlidingWindowCounter(num_buckets, bucket_ms, track_distinct)
                store[key] = w
            return w

    def _get_or_create_tumbling(self, key: str, window_ms: int) -> TumblingWindowAggregator:
        with self._lock:
            w = self._merchant_1m.get(key)
            if w is None:
                w = TumblingWindowAggregator(window_ms)
                self._merchant_1m[key] = w
            return w

    def extract_and_update(self, tx: TransactionEvent) -> FeatureSnapshot:
        # 5m sliding = 5 buckets x 60,000 ms
        u5m = self._get_or_create_sliding(self._user_5m, tx.user_id, 5, 60_000)
        # 1h sliding = 12 buckets x 300,000 ms (tracks distinct merchants)
        u1h = self._get_or_create_sliding(self._user_1h, tx.user_id, 12, 300_000, track_distinct=True)
        c5m = self._get_or_create_sliding(self._card_5m, tx.card_hash, 5, 60_000)
        # 24h sliding = 24 buckets x 3,600,000 ms (tracks distinct users on same device)
        d24h = self._get_or_create_sliding(
            self._device_24h, tx.device_id, 24, 3_600_000, track_distinct=True
        )
        m1m = self._get_or_create_tumbling(tx.merchant_id, 60_000)

        u_cnt_5m, _, _ = u5m.record_and_query(tx.timestamp_ms, tx.amount_cents)
        _, u_sum_1h, u_merch_1h = u1h.record_and_query(
            tx.timestamp_ms, tx.amount_cents, distinct_key=tx.merchant_id
        )
        c_cnt_5m, _, _ = c5m.record_and_query(tx.timestamp_ms, tx.amount_cents)
        _, _, dev_users_24h = d24h.record_and_query(
            tx.timestamp_ms, tx.amount_cents, distinct_key=tx.user_id
        )
        m_cnt_1m, _ = m1m.record_and_query(tx.timestamp_ms, tx.amount_cents)

        dist_km = 0.0
        vel_kmh = 0.0
        with self._lock:
            prev = self._user_last_geo.get(tx.user_id)
            if prev is not None and tx.timestamp_ms > prev.timestamp_ms:
                dist_km = haversine_km(prev.lat, prev.lon, tx.lat, tx.lon)
                dt_hours = (tx.timestamp_ms - prev.timestamp_ms) / 3_600_000.0
                if dt_hours > 0:
                    vel_kmh = dist_km / dt_hours
            if prev is None or tx.timestamp_ms >= prev.timestamp_ms:
                self._user_last_geo[tx.user_id] = _GeoState(tx.lat, tx.lon, tx.timestamp_ms)

        return FeatureSnapshot(
            transaction_id=tx.transaction_id,
            timestamp_ms=tx.timestamp_ms,
            amount_cents=tx.amount_cents,
            user_tx_count_5m=u_cnt_5m,
            user_spend_cents_1h=u_sum_1h,
            card_tx_count_5m=c_cnt_5m,
            device_distinct_users_24h=dev_users_24h,
            user_distinct_merchants_1h=u_merch_1h,
            geo_distance_km=round(dist_km, 2),
            geo_velocity_kmh=round(vel_kmh, 2),
            is_new_device=tx.is_new_device,
            tumbling_1m_merchant_tx_count=m_cnt_1m,
        )


# ---------------------------------------------------------------------------
# 4. Rules Engine (Active + Shadow Rules)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class FraudRule:
    rule_id: str
    priority: int  # Lower number = higher priority
    mode: RuleMode
    action: DecisionAction
    reason: str
    predicate: Callable[[TransactionEvent, FeatureSnapshot], bool]


class RuleEngine:
    """Priority-ordered rules engine supporting atomic snapshot reload & shadow rules."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rules: List[FraudRule] = []
        self._blocklisted_cards: Set[str] = set()
        self._allowlisted_users: Set[str] = set()

    def add_blocklisted_card(self, card_hash: str) -> None:
        with self._lock:
            self._blocklisted_cards.add(card_hash)

    def add_allowlisted_user(self, user_id: str) -> None:
        with self._lock:
            self._allowlisted_users.add(user_id)

    def set_rules(self, rules: List[FraudRule]) -> None:
        sorted_rules = sorted(rules, key=lambda r: r.priority)
        with self._lock:
            self._rules = sorted_rules

    def evaluate(
        self, tx: TransactionEvent, features: FeatureSnapshot
    ) -> Tuple[List[RuleHit], List[RuleHit]]:
        with self._lock:
            rules = list(self._rules)
            blocklisted = tx.card_hash in self._blocklisted_cards
            allowlisted = tx.user_id in self._allowlisted_users

        active_hits: List[RuleHit] = []
        shadow_hits: List[RuleHit] = []

        if blocklisted:
            active_hits.append(
                RuleHit(
                    rule_id="SYS_CARD_BLOCKLIST",
                    mode=RuleMode.ACTIVE,
                    action=DecisionAction.BLOCK,
                    priority=0,
                    reason="Card hash is on deterministic blocklist",
                )
            )
            return active_hits, shadow_hits

        if allowlisted:
            active_hits.append(
                RuleHit(
                    rule_id="SYS_VIP_ALLOWLIST",
                    mode=RuleMode.ACTIVE,
                    action=DecisionAction.ALLOW,
                    priority=0,
                    reason="User is allowlisted",
                )
            )

        for rule in rules:
            if rule.predicate(tx, features):
                hit = RuleHit(
                    rule_id=rule.rule_id,
                    mode=rule.mode,
                    action=rule.action,
                    priority=rule.priority,
                    reason=rule.reason,
                )
                if rule.mode == RuleMode.ACTIVE:
                    active_hits.append(hit)
                    if rule.action == DecisionAction.BLOCK:
                        # Short-circuit active evaluation on deterministic BLOCK
                        break
                else:
                    shadow_hits.append(hit)

        # Evaluate remaining shadow rules even if active short-circuited
        if active_hits and active_hits[-1].action == DecisionAction.BLOCK:
            seen_shadow = {h.rule_id for h in shadow_hits}
            for rule in rules:
                if rule.mode == RuleMode.SHADOW and rule.rule_id not in seen_shadow:
                    if rule.predicate(tx, features):
                        shadow_hits.append(
                            RuleHit(
                                rule_id=rule.rule_id,
                                mode=RuleMode.SHADOW,
                                action=rule.action,
                                priority=rule.priority,
                                reason=rule.reason,
                            )
                        )

        return active_hits, shadow_hits


# ---------------------------------------------------------------------------
# 5. ML Scorer (Strict Latency Deadline + Circuit Breaker Fallback)
# ---------------------------------------------------------------------------

class MLScorer:
    """Calibrated lightweight GBDT/logistic fraud scorer with timeout fallback."""

    def __init__(self, timeout_ms: float = 20.0, simulated_delay_ms: float = 0.0) -> None:
        self.timeout_ms = timeout_ms
        self.simulated_delay_ms = simulated_delay_ms
        self.consecutive_timeouts = 0
        self.circuit_open_until_ms = 0

    def score(self, features: FeatureSnapshot, now_ms: int) -> Optional[float]:
        if now_ms < self.circuit_open_until_ms:
            return None

        start = time.monotonic()
        if self.simulated_delay_ms > 0:
            # Cap sleep at timeout_ms to simulate deadline cancellation
            sleep_s = min(self.simulated_delay_ms, self.timeout_ms + 1.0) / 1000.0
            time.sleep(sleep_s)

        elapsed_ms = (time.monotonic() - start) * 1000.0
        if elapsed_ms > self.timeout_ms:
            self.consecutive_timeouts += 1
            if self.consecutive_timeouts >= 3:
                self.circuit_open_until_ms = now_ms + 5_000
            return None

        self.consecutive_timeouts = 0

        # Deterministic calibrated logistic risk model over feature snapshot
        z = -3.2
        z += min(features.amount_cents / 100_000.0, 3.0) * 0.65  # > $1000 raises risk
        z += max(0, features.card_tx_count_5m - 1) * 0.85
        z += max(0, features.device_distinct_users_24h - 1) * 1.10
        if features.geo_distance_km > 50.0 and features.geo_velocity_kmh > 900.0:
            z += 2.2
        if features.is_new_device:
            z += 0.75
        if features.user_spend_cents_1h > 500_000:  # > $5,000/hr
            z += 1.0

        prob = 1.0 / (1.0 + math.exp(-z))
        return round(prob, 4)


# ---------------------------------------------------------------------------
# 6. Score Fusion Policy & Feedback Loop Service
# ---------------------------------------------------------------------------

class ScoreFusionPolicy:
    def __init__(self, challenge_threshold: float = 0.55, block_threshold: float = 0.85) -> None:
        self.challenge_threshold = challenge_threshold
        self.block_threshold = block_threshold

    def fuse(
        self,
        tx: TransactionEvent,
        active_hits: List[RuleHit],
        ml_score: Optional[float],
    ) -> Tuple[DecisionAction, float, Tuple[str, ...], bool]:
        degraded = ml_score is None
        reasons: List[str] = [h.rule_id for h in active_hits]

        # 1. Explicit allowlist override (unless blocklisted, which returns early)
        if any(h.action == DecisionAction.ALLOW for h in active_hits) and not any(
            h.action == DecisionAction.BLOCK for h in active_hits
        ):
            return DecisionAction.ALLOW, ml_score if ml_score is not None else 0.05, tuple(reasons), degraded

        # 2. Hard deterministic BLOCK rule wins
        if any(h.action == DecisionAction.BLOCK for h in active_hits):
            score = max(0.95, ml_score or 0.95)
            return DecisionAction.BLOCK, score, tuple(reasons), degraded

        # 3. Degraded fallback when ML timed out
        if degraded:
            if any(h.action == DecisionAction.CHALLENGE for h in active_hits):
                return DecisionAction.CHALLENGE, 0.65, tuple(reasons + ["ML_TIMEOUT_DEGRADED"]), True
            if tx.amount_cents >= 200_000:  # >= $2,000 challenged conservatively without ML
                return DecisionAction.CHALLENGE, 0.60, tuple(reasons + ["ML_TIMEOUT_HIGH_AMT"]), True
            return DecisionAction.ALLOW, 0.20, tuple(reasons + ["ML_TIMEOUT_DEGRADED"]), True

        assert ml_score is not None
        has_challenge_rule = any(h.action == DecisionAction.CHALLENGE for h in active_hits)

        if ml_score >= self.block_threshold:
            return DecisionAction.BLOCK, ml_score, tuple(reasons + ["ML_HIGH_RISK"]), False
        if ml_score >= self.challenge_threshold or has_challenge_rule:
            fused = max(ml_score, 0.60) if has_challenge_rule else ml_score
            tag = reasons + (["ML_MEDIUM_RISK"] if ml_score >= self.challenge_threshold else [])
            return DecisionAction.CHALLENGE, fused, tuple(tag), False

        return DecisionAction.ALLOW, ml_score, tuple(reasons), False


@dataclass
class EvaluationAudit:
    transaction_id: str
    snapshot: FeatureSnapshot
    decision: FraudDecision
    label: Optional[FraudLabel] = None


@dataclass(frozen=True)
class RuleEffectivenessMetrics:
    rule_id: str
    labeled_triggers: int
    true_positives: int
    false_positives: int
    precision: float


class FeedbackLoopService:
    """Stores immutable FeatureSnapshots and joins delayed chargeback/analyst labels."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._audits: Dict[str, EvaluationAudit] = {}

    def record(self, snapshot: FeatureSnapshot, decision: FraudDecision) -> None:
        with self._lock:
            self._audits[snapshot.transaction_id] = EvaluationAudit(
                transaction_id=snapshot.transaction_id,
                snapshot=snapshot,
                decision=decision,
            )

    def ingest_label(self, transaction_id: str, label: FraudLabel) -> None:
        with self._lock:
            audit = self._audits.get(transaction_id)
            if audit is None:
                raise KeyError(f"Unknown transaction_id in audit log: {transaction_id}")
            audit.label = label

    def get_snapshot(self, transaction_id: str) -> FeatureSnapshot:
        with self._lock:
            return self._audits[transaction_id].snapshot

    def compute_rule_metrics(self, rule_id: str) -> RuleEffectivenessMetrics:
        with self._lock:
            audits = list(self._audits.values())

        triggers = 0
        tp = 0
        fp = 0
        for a in audits:
            if a.label is None:
                continue
            hit_active = rule_id in a.decision.reason_codes
            hit_shadow = any(s.rule_id == rule_id for s in a.decision.shadow_hits)
            if hit_active or hit_shadow:
                triggers += 1
                if a.label in (FraudLabel.CONFIRMED_FRAUD, FraudLabel.CHARGEBACK_FRAUD):
                    tp += 1
                else:
                    fp += 1

        precision = round(tp / triggers, 4) if triggers > 0 else 0.0
        return RuleEffectivenessMetrics(
            rule_id=rule_id,
            labeled_triggers=triggers,
            true_positives=tp,
            false_positives=fp,
            precision=precision,
        )


# ---------------------------------------------------------------------------
# 7. Top-Level Fraud Detection Engine
# ---------------------------------------------------------------------------

class FraudDetectionEngine:
    """Orchestrates idempotency, feature windows, active/shadow rules, ML & feedback."""

    def __init__(
        self,
        feature_store: Optional[OnlineFeatureStore] = None,
        rule_engine: Optional[RuleEngine] = None,
        ml_scorer: Optional[MLScorer] = None,
        fusion_policy: Optional[ScoreFusionPolicy] = None,
        feedback_service: Optional[FeedbackLoopService] = None,
    ) -> None:
        self.feature_store = feature_store or OnlineFeatureStore()
        self.rule_engine = rule_engine or RuleEngine()
        self.ml_scorer = ml_scorer or MLScorer()
        self.fusion_policy = fusion_policy or ScoreFusionPolicy()
        self.feedback_service = feedback_service or FeedbackLoopService()
        self._idempotency_lock = threading.Lock()
        self._idempotency_cache: Dict[str, FraudDecision] = {}

    def evaluate(self, tx: TransactionEvent) -> FraudDecision:
        with self._idempotency_lock:
            cached = self._idempotency_cache.get(tx.idempotency_key)
            if cached is not None:
                return cached

        t0 = time.monotonic()
        snapshot = self.feature_store.extract_and_update(tx)
        active_hits, shadow_hits = self.rule_engine.evaluate(tx, snapshot)
        ml_score = self.ml_scorer.score(snapshot, now_ms=tx.timestamp_ms)
        action, risk_score, reason_codes, degraded = self.fusion_policy.fuse(
            tx, active_hits, ml_score
        )
        latency_ms = round((time.monotonic() - t0) * 1000.0, 3)

        decision = FraudDecision(
            transaction_id=tx.transaction_id,
            action=action,
            risk_score=risk_score,
            reason_codes=reason_codes,
            shadow_hits=tuple(shadow_hits),
            degraded_mode=degraded,
            latency_ms=latency_ms,
            feature_snapshot=snapshot,
        )
        self.feedback_service.record(snapshot, decision)

        with self._idempotency_lock:
            self._idempotency_cache[tx.idempotency_key] = decision
        return decision


# ---------------------------------------------------------------------------
# 8. Comprehensive Test Suite
# ---------------------------------------------------------------------------

def build_default_rules() -> List[FraudRule]:
    return [
        FraudRule(
            rule_id="RULE_CARD_VELOCITY_5M",
            priority=10,
            mode=RuleMode.ACTIVE,
            action=DecisionAction.BLOCK,
            reason="Card exceeded 4 transactions in 5 minutes",
            predicate=lambda tx, f: f.card_tx_count_5m >= 4,
        ),
        FraudRule(
            rule_id="RULE_DEVICE_RING_24H",
            priority=20,
            mode=RuleMode.ACTIVE,
            action=DecisionAction.BLOCK,
            reason="Device linked to >= 3 distinct users in 24h",
            predicate=lambda tx, f: f.device_distinct_users_24h >= 3,
        ),
        FraudRule(
            rule_id="RULE_IMPOSSIBLE_TRAVEL",
            priority=30,
            mode=RuleMode.ACTIVE,
            action=DecisionAction.CHALLENGE,
            reason="Geo velocity > 900 km/h across > 50 km",
            predicate=lambda tx, f: f.geo_distance_km > 50.0 and f.geo_velocity_kmh > 900.0,
        ),
        FraudRule(
            rule_id="SHADOW_STRICT_HIGH_AMT",
            priority=40,
            mode=RuleMode.SHADOW,
            action=DecisionAction.BLOCK,
            reason="Candidate rule: block single tx >= $1,500 on new device",
            predicate=lambda tx, f: tx.amount_cents >= 150_000 and f.is_new_device,
        ),
    ]


def run_tests() -> None:
    print("Running Real-Time Fraud Detection LLD tests...")

    rules = RuleEngine()
    rules.set_rules(build_default_rules())
    engine = FraudDetectionEngine(rule_engine=rules)

    base_ts = 1_733_410_000_000

    # 1. Normal low-risk transaction -> ALLOW
    d1 = engine.evaluate(
        TransactionEvent(
            idempotency_key="idem-1",
            transaction_id="tx-1",
            user_id="u_1",
            card_hash="card_A",
            device_id="dev_1",
            merchant_id="m_coffee",
            amount_cents=1250,
            currency="USD",
            lat=37.7749,
            lon=-122.4194,
            timestamp_ms=base_ts,
        )
    )
    assert d1.action == DecisionAction.ALLOW
    assert d1.latency_ms < 50.0
    assert d1.feature_snapshot.user_tx_count_5m == 1

    # 2. Idempotency check: retrying same key does NOT increment 5m velocity count
    d1_retry = engine.evaluate(
        TransactionEvent(
            idempotency_key="idem-1",
            transaction_id="tx-1",
            user_id="u_1",
            card_hash="card_A",
            device_id="dev_1",
            merchant_id="m_coffee",
            amount_cents=1250,
            currency="USD",
            lat=37.7749,
            lon=-122.4194,
            timestamp_ms=base_ts + 1000,
        )
    )
    assert d1_retry is d1
    assert d1_retry.feature_snapshot.user_tx_count_5m == 1

    # 3. Impossible travel (SF -> London in 10 minutes) -> CHALLENGE
    d_travel = engine.evaluate(
        TransactionEvent(
            idempotency_key="idem-2",
            transaction_id="tx-2",
            user_id="u_1",
            card_hash="card_A",
            device_id="dev_1",
            merchant_id="m_air",
            amount_cents=25000,
            currency="USD",
            lat=51.5072,
            lon=-0.1276,
            timestamp_ms=base_ts + 600_000,  # +10 min
        )
    )
    assert d_travel.action in (DecisionAction.CHALLENGE, DecisionAction.BLOCK)
    assert "RULE_IMPOSSIBLE_TRAVEL" in d_travel.reason_codes
    assert d_travel.feature_snapshot.geo_velocity_kmh > 40_000.0

    # 4. Card testing burst: 4th tx on card_B within 5m triggers RULE_CARD_VELOCITY_5M -> BLOCK
    for i in range(3):
        res = engine.evaluate(
            TransactionEvent(
                idempotency_key=f"burst-{i}",
                transaction_id=f"tx-burst-{i}",
                user_id=f"u_b_{i}",
                card_hash="card_B",
                device_id=f"dev_b_{i}",
                merchant_id="m_digital",
                amount_cents=500,
                currency="USD",
                lat=40.7128,
                lon=-74.0060,
                timestamp_ms=base_ts + i * 5_000,
            )
        )
        assert res.action == DecisionAction.ALLOW

    d_burst_block = engine.evaluate(
        TransactionEvent(
            idempotency_key="burst-3",
            transaction_id="tx-burst-3",
            user_id="u_b_3",
            card_hash="card_B",
            device_id="dev_b_3",
            merchant_id="m_digital",
            amount_cents=500,
            currency="USD",
            lat=40.7128,
            lon=-74.0060,
            timestamp_ms=base_ts + 20_000,
        )
    )
    assert d_burst_block.action == DecisionAction.BLOCK
    assert "RULE_CARD_VELOCITY_5M" in d_burst_block.reason_codes

    # 5. Sliding window expiry: 6 minutes later, card_B's 5m window resets to 1
    d_after_expiry = engine.evaluate(
        TransactionEvent(
            idempotency_key="burst-later",
            transaction_id="tx-burst-later",
            user_id="u_b_later",
            card_hash="card_B",
            device_id="dev_b_later",
            merchant_id="m_digital",
            amount_cents=500,
            currency="USD",
            lat=40.7128,
            lon=-74.0060,
            timestamp_ms=base_ts + 360_000,  # +6 min
        )
    )
    assert d_after_expiry.feature_snapshot.card_tx_count_5m == 1
    assert d_after_expiry.action == DecisionAction.ALLOW

    # 6. Shadow rule isolation: triggers SHADOW_STRICT_HIGH_AMT without blocking live decision
    d_shadow = engine.evaluate(
        TransactionEvent(
            idempotency_key="shadow-1",
            transaction_id="tx-shadow-1",
            user_id="u_vip_shadow",
            card_hash="card_shadow",
            device_id="dev_shadow",
            merchant_id="m_luxury",
            amount_cents=160_000,  # $1,600 on new device
            currency="USD",
            lat=34.0522,
            lon=-118.2437,
            timestamp_ms=base_ts,
            is_new_device=True,
        )
    )
    assert any(h.rule_id == "SHADOW_STRICT_HIGH_AMT" for h in d_shadow.shadow_hits)
    assert "SHADOW_STRICT_HIGH_AMT" not in d_shadow.reason_codes
    assert d_shadow.action != DecisionAction.BLOCK  # Shadow rule never blocks!

    # 7. Feedback loop + immutable snapshot + shadow rule precision tracking
    engine.feedback_service.ingest_label("tx-shadow-1", FraudLabel.CHARGEBACK_FRAUD)
    metrics = engine.feedback_service.compute_rule_metrics("SHADOW_STRICT_HIGH_AMT")
    assert metrics.labeled_triggers == 1 and metrics.true_positives == 1 and metrics.precision == 1.0
    assert engine.feedback_service.get_snapshot("tx-shadow-1").amount_cents == 160_000

    # 8. ML Scorer Timeout & Circuit-Breaker Graceful Degradation
    slow_ml = MLScorer(timeout_ms=5.0, simulated_delay_ms=12.0)
    degraded_engine = FraudDetectionEngine(rule_engine=rules, ml_scorer=slow_ml)
    for i in range(3):
        deg = degraded_engine.evaluate(
            TransactionEvent(
                idempotency_key=f"deg-{i}",
                transaction_id=f"tx-deg-{i}",
                user_id=f"u_deg_{i}",
                card_hash=f"card_deg_{i}",
                device_id=f"dev_deg_{i}",
                merchant_id="m_1",
                amount_cents=250_000,  # >= $2,000 triggers conservative CHALLENGE in degraded mode
                currency="USD",
                lat=37.0,
                lon=-122.0,
                timestamp_ms=base_ts + i * 1000,
            )
        )
        assert deg.degraded_mode is True
        assert deg.action == DecisionAction.CHALLENGE
    assert slow_ml.circuit_open_until_ms > base_ts

    # 9. Concurrent multi-threaded evaluation safety
    errors: List[Exception] = []

    def worker(tid: int) -> None:
        try:
            for i in range(30):
                engine.evaluate(
                    TransactionEvent(
                        idempotency_key=f"conc-{tid}-{i}",
                        transaction_id=f"tx-conc-{tid}-{i}",
                        user_id=f"u_conc_{tid}",
                        card_hash=f"card_conc_{tid}_{i % 10}",
                        device_id=f"dev_conc_{tid}",
                        merchant_id=f"m_{i % 5}",
                        amount_cents=2500 + i,
                        currency="USD",
                        lat=37.7749,
                        lon=-122.4194,
                        timestamp_ms=base_ts + i * 200,
                    )
                )
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, f"Concurrent errors: {errors}"

    print("All Real-Time Fraud Detection LLD tests passed!")


if __name__ == "__main__":
    run_tests()
