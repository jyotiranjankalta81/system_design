"""Low-Level Design (LLD) reference implementation for a Real-Time Stock Price System
(Tick Normalization, OHLCV Aggregation, Sharded WebSocket Fan-Out, Slow-Client
Conflation & Snapshot+Delta Sequence Recovery).

Demonstrates:
- Exact integer tick arithmetic (1 tick = $0.0001; NEVER floats for prices or sums)
- `FeedNormalizer`: normalizes heterogeneous exchange formats (cents, price4, decimal_str)
  and deduplicates redundant A/B multicast lines by `(exchange, symbol, exchange_seq)`
- `CandleAggregator`: multi-interval (`1s`, `1m`) OHLCV + integer VWAP tumbling windows
  with rollover emission and late-tick correction handling
- `SymbolPubSubBroker`: per-symbol monotonic `seq_num`, bounded delta ring buffer, and
  point-in-time `MarketSnapshot` capture
- `SubscriptionRegistry`: O(1) bidirectional `symbol <-> client_id` index, max watchlist
  cap per client, and upstream ref-counting (gateways subscribe only to watched symbols)
- `ConflatingClientQueue`: last-value-wins per-symbol conflation for `QUOTE` bursts so
  slow clients get the freshest quote without memory blowup, plus hard eviction on overflow
- `WebSocketGatewayShard` & `ClientSyncSession`: Snapshot + Delta sequence gap recovery
  (`buffer deltas -> fetch snapshot_seq -> discard <= snapshot_seq -> replay > snapshot_seq`).
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, replace
from decimal import Decimal
from enum import Enum
from typing import Deque, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models, Enums & Exceptions
# ---------------------------------------------------------------------------

TICKS_PER_DOLLAR = 10_000  # 1 tick = $0.0001


class TickKind(str, Enum):
    QUOTE = "QUOTE"
    TRADE = "TRADE"


class EventType(str, Enum):
    QUOTE = "QUOTE"
    TRADE = "TRADE"
    CANDLE = "CANDLE"


class PriceEncoding(str, Enum):
    PRICE4 = "PRICE4"           # Already 1e-4 ticks
    CENTS = "CENTS"             # 1e-2 dollars -> multiply by 100
    DECIMAL_STR = "DECIMAL_STR" # String decimal e.g. "185.2450"


class MarketDataError(Exception):
    """Base error for real-time market data pipeline."""


class SubscriptionLimitError(MarketDataError):
    """Raised when a client exceeds max allowed symbol subscriptions."""


class SlowConsumerError(MarketDataError):
    """Raised when a slow client's non-conflated queue overflows capacity."""


@dataclass(frozen=True)
class RawFeedTick:
    exchange: str
    line_id: str          # "A" or "B" redundant multicast feed
    exchange_seq: int
    symbol: str
    kind: TickKind
    encoding: PriceEncoding
    bid_raw: Optional[int | str] = None
    ask_raw: Optional[int | str] = None
    bid_size: int = 0
    ask_size: int = 0
    trade_price_raw: Optional[int | str] = None
    trade_size: int = 0
    exchange_ts_ms: int = 0


@dataclass(frozen=True)
class NormalizedTick:
    symbol: str
    kind: TickKind
    bid_ticks: int
    ask_ticks: int
    bid_size: int
    ask_size: int
    last_ticks: int
    last_size: int
    exchange_ts_ms: int


@dataclass
class CandleBar:
    symbol: str
    interval_sec: int
    bucket_start_ms: int
    open_ticks: int
    high_ticks: int
    low_ticks: int
    close_ticks: int
    volume: int
    notional_ticks: int  # sum(price_ticks * volume) for exact integer VWAP
    last_trade_ts_ms: int
    is_closed: bool = False
    is_correction: bool = False

    @property
    def vwap_ticks(self) -> int:
        return self.notional_ticks // self.volume if self.volume > 0 else self.close_ticks

    def to_snapshot_tuple(self) -> Tuple[int, int, int, int, int, int, int, bool, bool]:
        return (
            self.bucket_start_ms,
            self.open_ticks,
            self.high_ticks,
            self.low_ticks,
            self.close_ticks,
            self.volume,
            self.vwap_ticks,
            self.is_closed,
            self.is_correction,
        )


@dataclass(frozen=True)
class SequencedMarketEvent:
    event_type: EventType
    symbol: str
    seq_num: int
    timestamp_ms: int
    bid_ticks: int = 0
    ask_ticks: int = 0
    last_ticks: int = 0
    last_size: int = 0
    interval_sec: int = 0
    candle_data: Optional[Tuple[int, int, int, int, int, int, int, bool, bool]] = None
    conflated_count: int = 0


@dataclass(frozen=True)
class MarketSnapshot:
    symbol: str
    snapshot_seq: int
    bid_ticks: int
    ask_ticks: int
    last_ticks: int
    candles: Dict[int, Tuple[int, int, int, int, int, int, int, bool, bool]]


# ---------------------------------------------------------------------------
# 2. Feed Normalizer (A/B Line Dedup + Exact Integer Tick Conversion)
# ---------------------------------------------------------------------------

class FeedNormalizer:
    """Normalizes heterogeneous exchange feeds and deduplicates redundant A/B lines."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._high_water_seq: Dict[Tuple[str, str], int] = {}

    @staticmethod
    def _to_ticks(raw: Optional[int | str], encoding: PriceEncoding) -> int:
        if raw is None:
            return 0
        if encoding == PriceEncoding.PRICE4:
            return int(raw)
        if encoding == PriceEncoding.CENTS:
            return int(raw) * 100
        if encoding == PriceEncoding.DECIMAL_STR:
            return int((Decimal(str(raw)) * TICKS_PER_DOLLAR).to_integral_exact())
        raise ValueError(f"Unsupported price encoding: {encoding}")

    def normalize(self, raw: RawFeedTick) -> Optional[NormalizedTick]:
        key = (raw.exchange, raw.symbol)
        with self._lock:
            prev_seq = self._high_water_seq.get(key, 0)
            if raw.exchange_seq <= prev_seq:
                # Duplicate from slower Line B or stale out-of-order feed packet
                return None
            self._high_water_seq[key] = raw.exchange_seq

        return NormalizedTick(
            symbol=raw.symbol,
            kind=raw.kind,
            bid_ticks=self._to_ticks(raw.bid_raw, raw.encoding),
            ask_ticks=self._to_ticks(raw.ask_raw, raw.encoding),
            bid_size=raw.bid_size,
            ask_size=raw.ask_size,
            last_ticks=self._to_ticks(raw.trade_price_raw, raw.encoding),
            last_size=raw.trade_size,
            exchange_ts_ms=raw.exchange_ts_ms,
        )


# ---------------------------------------------------------------------------
# 3. Real-Time OHLCV + VWAP Candle Aggregator (With Late-Tick Corrections)
# ---------------------------------------------------------------------------

class CandleAggregator:
    """Maintains multi-timeframe tumbling OHLCV + VWAP candles in memory."""

    def __init__(self, intervals_sec: Tuple[int, ...] = (1, 60), max_history_bars: int = 5) -> None:
        self.intervals_sec = intervals_sec
        self.max_history_bars = max_history_bars
        self._lock = threading.Lock()
        # (symbol, interval_sec) -> deque[CandleBar] ordered ascending by bucket_start_ms
        self._bars: Dict[Tuple[str, int], Deque[CandleBar]] = {}

    def on_trade(self, tick: NormalizedTick) -> List[CandleBar]:
        if tick.kind != TickKind.TRADE or tick.last_size <= 0:
            return []

        emitted: List[CandleBar] = []
        with self._lock:
            for interval_sec in self.intervals_sec:
                interval_ms = interval_sec * 1000
                bucket_start = (tick.exchange_ts_ms // interval_ms) * interval_ms
                key = (tick.symbol, interval_sec)
                history = self._bars.get(key)
                if history is None:
                    history = deque(maxlen=self.max_history_bars)
                    self._bars[key] = history

                px = tick.last_ticks
                sz = tick.last_size

                if not history or bucket_start > history[-1].bucket_start_ms:
                    # Close previous active bar if present
                    if history and not history[-1].is_closed:
                        history[-1].is_closed = True
                        emitted.append(replace(history[-1]))

                    new_bar = CandleBar(
                        symbol=tick.symbol,
                        interval_sec=interval_sec,
                        bucket_start_ms=bucket_start,
                        open_ticks=px,
                        high_ticks=px,
                        low_ticks=px,
                        close_ticks=px,
                        volume=sz,
                        notional_ticks=px * sz,
                        last_trade_ts_ms=tick.exchange_ts_ms,
                    )
                    history.append(new_bar)
                    emitted.append(replace(new_bar))
                elif bucket_start == history[-1].bucket_start_ms:
                    bar = history[-1]
                    bar.high_ticks = max(bar.high_ticks, px)
                    bar.low_ticks = min(bar.low_ticks, px)
                    if tick.exchange_ts_ms >= bar.last_trade_ts_ms:
                        bar.close_ticks = px
                        bar.last_trade_ts_ms = tick.exchange_ts_ms
                    bar.volume += sz
                    bar.notional_ticks += px * sz
                    emitted.append(replace(bar))
                else:
                    # Late tick belonging to a recently closed retained bucket
                    for past_bar in history:
                        if past_bar.bucket_start_ms == bucket_start:
                            past_bar.high_ticks = max(past_bar.high_ticks, px)
                            past_bar.low_ticks = min(past_bar.low_ticks, px)
                            if tick.exchange_ts_ms >= past_bar.last_trade_ts_ms:
                                past_bar.close_ticks = px
                                past_bar.last_trade_ts_ms = tick.exchange_ts_ms
                            past_bar.volume += sz
                            past_bar.notional_ticks += px * sz
                            past_bar.is_correction = True
                            emitted.append(replace(past_bar))
                            break
        return emitted

    def get_latest_bars(self, symbol: str) -> Dict[int, CandleBar]:
        out: Dict[int, CandleBar] = {}
        with self._lock:
            for interval_sec in self.intervals_sec:
                hist = self._bars.get((symbol, interval_sec))
                if hist:
                    out[interval_sec] = replace(hist[-1])
        return out


# ---------------------------------------------------------------------------
# 4. Subscription Registry & Conflating Slow-Client Queue
# ---------------------------------------------------------------------------

class SubscriptionRegistry:
    """Bidirectional O(1) index for symbol <-> client_id with watchlist caps."""

    def __init__(self, max_symbols_per_client: int = 50) -> None:
        self.max_symbols_per_client = max_symbols_per_client
        self._lock = threading.Lock()
        self._symbol_to_clients: Dict[str, Set[str]] = {}
        self._client_to_symbols: Dict[str, Set[str]] = {}

    def subscribe(self, client_id: str, symbol: str) -> bool:
        """Subscribe client to symbol. Returns True if upstream gateway refcount went 0 -> 1."""
        with self._lock:
            c_syms = self._client_to_symbols.setdefault(client_id, set())
            if symbol in c_syms:
                return False
            if len(c_syms) >= self.max_symbols_per_client:
                raise SubscriptionLimitError(
                    f"Client {client_id} reached max subscription limit ({self.max_symbols_per_client})"
                )
            c_syms.add(symbol)
            s_clients = self._symbol_to_clients.setdefault(symbol, set())
            became_active = len(s_clients) == 0
            s_clients.add(client_id)
            return became_active

    def unsubscribe(self, client_id: str, symbol: str) -> bool:
        """Unsubscribe client. Returns True if upstream gateway refcount dropped 1 -> 0."""
        with self._lock:
            c_syms = self._client_to_symbols.get(client_id)
            if not c_syms or symbol not in c_syms:
                return False
            c_syms.remove(symbol)
            s_clients = self._symbol_to_clients.get(symbol)
            if s_clients:
                s_clients.discard(client_id)
                if not s_clients:
                    del self._symbol_to_clients[symbol]
                    return True
            return False

    def remove_client(self, client_id: str) -> List[str]:
        """Remove disconnected client and return symbols whose refcount hit 0."""
        with self._lock:
            syms = self._client_to_symbols.pop(client_id, set())
            orphaned: List[str] = []
            for sym in syms:
                clients = self._symbol_to_clients.get(sym)
                if clients:
                    clients.discard(client_id)
                    if not clients:
                        del self._symbol_to_clients[sym]
                        orphaned.append(sym)
            return orphaned

    def get_subscribers(self, symbol: str) -> Set[str]:
        with self._lock:
            return set(self._symbol_to_clients.get(symbol, ()))


class ConflatingClientQueue:
    """Per-client bounded outbound queue with last-value-wins QUOTE conflation.

    - QUOTE events overwrite pending quotes for the same symbol in-place, capping
      quote memory at O(subscribed_symbols) regardless of exchange tick bursts.
    - TRADE/CANDLE events use a bounded FIFO queue and raise SlowConsumerError
      when capacity is exceeded so stalled clients are evicted before OOM.
    """

    def __init__(self, max_non_conflated: int = 128) -> None:
        self.max_non_conflated = max_non_conflated
        self._lock = threading.Lock()
        self._pending_quotes: Dict[str, SequencedMarketEvent] = {}
        self._dirty_quote_symbols: Deque[str] = deque()
        self._non_conflated: Deque[SequencedMarketEvent] = deque()
        self.total_conflated = 0

    def enqueue(self, event: SequencedMarketEvent) -> None:
        with self._lock:
            if event.event_type == EventType.QUOTE:
                existing = self._pending_quotes.get(event.symbol)
                if existing is not None:
                    merged_count = existing.conflated_count + 1
                    self._pending_quotes[event.symbol] = replace(
                        event, conflated_count=merged_count
                    )
                    self.total_conflated += 1
                else:
                    self._pending_quotes[event.symbol] = event
                    self._dirty_quote_symbols.append(event.symbol)
                return

            if len(self._non_conflated) >= self.max_non_conflated:
                raise SlowConsumerError("Slow client non-conflated buffer overflow")
            self._non_conflated.append(event)

    def drain(self, max_frames: int = 64) -> List[SequencedMarketEvent]:
        out: List[SequencedMarketEvent] = []
        with self._lock:
            while len(out) < max_frames and (self._dirty_quote_symbols or self._non_conflated):
                if self._dirty_quote_symbols:
                    sym = self._dirty_quote_symbols.popleft()
                    q_ev = self._pending_quotes.pop(sym, None)
                    if q_ev is not None:
                        out.append(q_ev)
                if len(out) < max_frames and self._non_conflated:
                    out.append(self._non_conflated.popleft())
        return out


# ---------------------------------------------------------------------------
# 5. Sharded WebSocket Gateway & Symbol Pub/Sub Broker
# ---------------------------------------------------------------------------

class WebSocketGatewayShard:
    """Connection-sharded WebSocket gateway managing client sessions & fan-out."""

    def __init__(
        self,
        shard_id: int,
        max_symbols_per_client: int = 50,
        max_non_conflated_per_client: int = 128,
    ) -> None:
        self.shard_id = shard_id
        self.registry = SubscriptionRegistry(max_symbols_per_client=max_symbols_per_client)
        self.max_non_conflated_per_client = max_non_conflated_per_client
        self._lock = threading.Lock()
        self._client_queues: Dict[str, ConflatingClientQueue] = {}
        self._watched_upstream_symbols: Set[str] = set()
        self.evicted_clients: List[str] = []

    def connect(self, client_id: str) -> None:
        with self._lock:
            self._client_queues[client_id] = ConflatingClientQueue(
                max_non_conflated=self.max_non_conflated_per_client
            )

    def disconnect(self, client_id: str) -> None:
        orphaned = self.registry.remove_client(client_id)
        with self._lock:
            self._client_queues.pop(client_id, None)
            for sym in orphaned:
                self._watched_upstream_symbols.discard(sym)

    def subscribe(self, client_id: str, symbol: str) -> None:
        with self._lock:
            if client_id not in self._client_queues:
                raise MarketDataError(f"Client {client_id} not connected")
        became_active = self.registry.subscribe(client_id, symbol)
        if became_active:
            with self._lock:
                self._watched_upstream_symbols.add(symbol)

    def unsubscribe(self, client_id: str, symbol: str) -> None:
        became_empty = self.registry.unsubscribe(client_id, symbol)
        if became_empty:
            with self._lock:
                self._watched_upstream_symbols.discard(symbol)

    def is_watching_upstream(self, symbol: str) -> bool:
        with self._lock:
            return symbol in self._watched_upstream_symbols

    def on_market_event(self, event: SequencedMarketEvent) -> None:
        if not self.is_watching_upstream(event.symbol):
            return
        subscribers = self.registry.get_subscribers(event.symbol)
        to_evict: List[str] = []
        with self._lock:
            for cid in subscribers:
                q = self._client_queues.get(cid)
                if q is None:
                    continue
                try:
                    q.enqueue(event)
                except SlowConsumerError:
                    to_evict.append(cid)

        for cid in to_evict:
            self.disconnect(cid)
            with self._lock:
                self.evicted_clients.append(cid)

    def poll_client(self, client_id: str, max_frames: int = 64) -> List[SequencedMarketEvent]:
        with self._lock:
            q = self._client_queues.get(client_id)
            if q is None:
                raise MarketDataError(f"Client {client_id} disconnected or evicted")
        return q.drain(max_frames=max_frames)


class SymbolPubSubBroker:
    """Symbol-partitioned Pub/Sub, sequence generator, Candle trigger & Snapshot store."""

    def __init__(self, candle_aggregator: CandleAggregator, delta_ring_size: int = 512) -> None:
        self.candle_aggregator = candle_aggregator
        self.delta_ring_size = delta_ring_size
        self._lock = threading.Lock()
        self._seq_by_symbol: Dict[str, int] = {}
        self._latest_l1: Dict[str, Tuple[int, int, int]] = {}  # (bid, ask, last)
        self._delta_rings: Dict[str, Deque[SequencedMarketEvent]] = {}
        self._gateways: List[WebSocketGatewayShard] = []

    def register_gateway(self, gw: WebSocketGatewayShard) -> None:
        with self._lock:
            self._gateways.append(gw)

    def _emit_to_gateways(self, ev: SequencedMarketEvent) -> None:
        with self._lock:
            gws = list(self._gateways)
        for gw in gws:
            gw.on_market_event(ev)

    def publish_tick(self, tick: NormalizedTick) -> List[SequencedMarketEvent]:
        events: List[SequencedMarketEvent] = []
        with self._lock:
            prev_bid, prev_ask, prev_last = self._latest_l1.get(tick.symbol, (0, 0, 0))
            bid = tick.bid_ticks if tick.bid_ticks > 0 else prev_bid
            ask = tick.ask_ticks if tick.ask_ticks > 0 else prev_ask
            last = tick.last_ticks if tick.last_ticks > 0 else prev_last
            self._latest_l1[tick.symbol] = (bid, ask, last)

            seq = self._seq_by_symbol.get(tick.symbol, 0) + 1
            self._seq_by_symbol[tick.symbol] = seq

            ev = SequencedMarketEvent(
                event_type=EventType.QUOTE if tick.kind == TickKind.QUOTE else EventType.TRADE,
                symbol=tick.symbol,
                seq_num=seq,
                timestamp_ms=tick.exchange_ts_ms,
                bid_ticks=bid,
                ask_ticks=ask,
                last_ticks=last,
                last_size=tick.last_size,
            )
            ring = self._delta_rings.setdefault(tick.symbol, deque(maxlen=self.delta_ring_size))
            ring.append(ev)
            events.append(ev)

        self._emit_to_gateways(ev)

        if tick.kind == TickKind.TRADE:
            candles = self.candle_aggregator.on_trade(tick)
            for bar in candles:
                with self._lock:
                    seq = self._seq_by_symbol[tick.symbol] + 1
                    self._seq_by_symbol[tick.symbol] = seq
                    bid, ask, last = self._latest_l1[tick.symbol]
                    c_ev = SequencedMarketEvent(
                        event_type=EventType.CANDLE,
                        symbol=tick.symbol,
                        seq_num=seq,
                        timestamp_ms=tick.exchange_ts_ms,
                        bid_ticks=bid,
                        ask_ticks=ask,
                        last_ticks=last,
                        interval_sec=bar.interval_sec,
                        candle_data=bar.to_snapshot_tuple(),
                    )
                    self._delta_rings[tick.symbol].append(c_ev)
                    events.append(c_ev)
                self._emit_to_gateways(c_ev)

        return events

    def get_snapshot(self, symbol: str) -> MarketSnapshot:
        with self._lock:
            seq = self._seq_by_symbol.get(symbol, 0)
            bid, ask, last = self._latest_l1.get(symbol, (0, 0, 0))
        bars = self.candle_aggregator.get_latest_bars(symbol)
        return MarketSnapshot(
            symbol=symbol,
            snapshot_seq=seq,
            bid_ticks=bid,
            ask_ticks=ask,
            last_ticks=last,
            candles={k: v.to_snapshot_tuple() for k, v in bars.items()},
        )

    def get_deltas_since(self, symbol: str, from_seq_exclusive: int) -> Optional[List[SequencedMarketEvent]]:
        """Return deltas > from_seq_exclusive, or None if ring buffer already evicted them."""
        with self._lock:
            ring = self._delta_rings.get(symbol)
            if not ring:
                return []
            if from_seq_exclusive < ring[0].seq_num - 1:
                return None  # Caller must use full Snapshot recovery
            return [ev for ev in ring if ev.seq_num > from_seq_exclusive]


# ---------------------------------------------------------------------------
# 6. Client Snapshot + Delta Sequence Recovery Session
# ---------------------------------------------------------------------------

class ClientSyncSession:
    """Client-side state machine implementing gap detection + snapshot/delta stitch."""

    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self.last_seq: int = 0
        self.bid_ticks: int = 0
        self.ask_ticks: int = 0
        self.last_ticks: int = 0
        self.candles: Dict[int, Tuple[int, int, int, int, int, int, int, bool, bool]] = {}
        self.in_recovery: bool = False
        self._buffered_deltas: List[SequencedMarketEvent] = []
        self.gap_recoveries: int = 0

    def _apply_event(self, ev: SequencedMarketEvent) -> None:
        self.bid_ticks = ev.bid_ticks
        self.ask_ticks = ev.ask_ticks
        self.last_ticks = ev.last_ticks
        if ev.event_type == EventType.CANDLE and ev.candle_data is not None:
            self.candles[ev.interval_sec] = ev.candle_data
        self.last_seq = ev.seq_num

    def on_ws_message(self, ev: SequencedMarketEvent) -> bool:
        """Process incoming WS frame. Returns False if a sequence gap was detected."""
        if ev.seq_num <= self.last_seq:
            return True  # Idempotent duplicate skip

        if self.in_recovery:
            self._buffered_deltas.append(ev)
            return False

        if self.last_seq != 0 and ev.seq_num != self.last_seq + 1:
            # Sequence gap detected! Buffer incoming live deltas until snapshot reconciles.
            self.in_recovery = True
            self._buffered_deltas.append(ev)
            return False

        self._apply_event(ev)
        return True

    def reconcile_snapshot(self, snapshot: MarketSnapshot) -> None:
        self.bid_ticks = snapshot.bid_ticks
        self.ask_ticks = snapshot.ask_ticks
        self.last_ticks = snapshot.last_ticks
        self.candles = dict(snapshot.candles)
        self.last_seq = snapshot.snapshot_seq

        # Sort and replay only deltas strictly newer than snapshot_seq
        self._buffered_deltas.sort(key=lambda e: e.seq_num)
        for ev in self._buffered_deltas:
            if ev.seq_num > self.last_seq:
                self._apply_event(ev)

        self._buffered_deltas.clear()
        self.in_recovery = False
        self.gap_recoveries += 1


# ---------------------------------------------------------------------------
# 7. Comprehensive Test Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    print("Running Real-Time Stock Price System LLD tests...")

    normalizer = FeedNormalizer()
    candles = CandleAggregator(intervals_sec=(1, 60), max_history_bars=5)
    broker = SymbolPubSubBroker(candle_aggregator=candles, delta_ring_size=50)

    gw0 = WebSocketGatewayShard(shard_id=0, max_symbols_per_client=3, max_non_conflated_per_client=20)
    gw1 = WebSocketGatewayShard(shard_id=1, max_symbols_per_client=3, max_non_conflated_per_client=20)
    broker.register_gateway(gw0)
    broker.register_gateway(gw1)

    # 1. Heterogeneous feed normalization & A/B line dedup
    t_a = RawFeedTick(
        exchange="NASDAQ",
        line_id="A",
        exchange_seq=1,
        symbol="AAPL",
        kind=TickKind.QUOTE,
        encoding=PriceEncoding.DECIMAL_STR,
        bid_raw="185.2400",
        ask_raw="185.2500",
        bid_size=300,
        ask_size=400,
        exchange_ts_ms=60_000,
    )
    t_b_dup = replace(t_a, line_id="B")  # Duplicate slower Line B
    n1 = normalizer.normalize(t_a)
    assert n1 is not None and n1.bid_ticks == 1_852_400 and n1.ask_ticks == 1_852_500
    assert normalizer.normalize(t_b_dup) is None

    # 2. Upstream ref-counted subscriptions & watchlist limits
    gw0.connect("fast_client")
    gw0.connect("slow_client")
    gw1.connect("pro_client")

    gw0.subscribe("fast_client", "AAPL")
    gw0.subscribe("slow_client", "AAPL")
    assert gw0.is_watching_upstream("AAPL") is True
    assert gw1.is_watching_upstream("AAPL") is False  # gw1 has 0 AAPL watchers!

    # Max symbols per client cap check
    gw0.subscribe("fast_client", "NVDA")
    gw0.subscribe("fast_client", "MSFT")
    try:
        gw0.subscribe("fast_client", "GOOG")
        assert False, "Expected SubscriptionLimitError"
    except SubscriptionLimitError:
        pass

    # 3. Slow-client quote conflation (50 rapid quotes -> slow_client gets 1 conflated latest quote)
    for i in range(50):
        raw_q = RawFeedTick(
            exchange="NASDAQ",
            line_id="A",
            exchange_seq=10 + i,
            symbol="AAPL",
            kind=TickKind.QUOTE,
            encoding=PriceEncoding.CENTS,
            bid_raw=18520 + i,
            ask_raw=18521 + i,
            exchange_ts_ms=60_100 + i,
        )
        nt = normalizer.normalize(raw_q)
        assert nt is not None
        broker.publish_tick(nt)
        # fast_client drains immediately; slow_client does NOT drain yet!
        fast_frames = gw0.poll_client("fast_client")
        assert len(fast_frames) == 1 and fast_frames[0].bid_ticks == (18520 + i) * 100

    slow_frames = gw0.poll_client("slow_client")
    assert len(slow_frames) == 1
    assert slow_frames[0].bid_ticks == (18520 + 49) * 100
    assert slow_frames[0].conflated_count == 49
    assert gw1.is_watching_upstream("AAPL") is False

    # 4. OHLCV + VWAP aggregation, rollover & late-tick correction
    tr1 = normalizer.normalize(
        RawFeedTick(
            exchange="NASDAQ", line_id="A", exchange_seq=100, symbol="AAPL",
            kind=TickKind.TRADE, encoding=PriceEncoding.PRICE4,
            trade_price_raw=1_850_000, trade_size=100, exchange_ts_ms=60_200,
        )
    )
    tr2 = normalizer.normalize(
        RawFeedTick(
            exchange="NASDAQ", line_id="A", exchange_seq=101, symbol="AAPL",
            kind=TickKind.TRADE, encoding=PriceEncoding.PRICE4,
            trade_price_raw=1_860_000, trade_size=300, exchange_ts_ms=60_800,
        )
    )
    assert tr1 is not None and tr2 is not None
    broker.publish_tick(tr1)
    broker.publish_tick(tr2)
    gw0.poll_client("fast_client", max_frames=50)

    bars_aapl = candles.get_latest_bars("AAPL")
    bar_1s = bars_aapl[1]
    assert bar_1s.open_ticks == 1_850_000 and bar_1s.high_ticks == 1_860_000
    assert bar_1s.close_ticks == 1_860_000 and bar_1s.volume == 400
    # VWAP = (1850000*100 + 1860000*300) // 400 = 1857500
    assert bar_1s.vwap_ticks == 1_857_500

    # Rollover into next 1s bucket (ts=61_100) closes 60_000 bar
    tr3 = normalizer.normalize(
        RawFeedTick(
            exchange="NASDAQ", line_id="A", exchange_seq=102, symbol="AAPL",
            kind=TickKind.TRADE, encoding=PriceEncoding.PRICE4,
            trade_price_raw=1_855_000, trade_size=50, exchange_ts_ms=61_100,
        )
    )
    assert tr3 is not None
    evs_roll = broker.publish_tick(tr3)
    gw0.poll_client("fast_client", max_frames=50)
    closed_1s = [
        e for e in evs_roll if e.event_type == EventType.CANDLE and e.interval_sec == 1 and e.candle_data and e.candle_data[7]
    ]
    assert len(closed_1s) == 1

    # Late trade arriving for closed 60_000 bucket (high=1_870_000) triggers correction
    tr_late = normalizer.normalize(
        RawFeedTick(
            exchange="NASDAQ", line_id="A", exchange_seq=103, symbol="AAPL",
            kind=TickKind.TRADE, encoding=PriceEncoding.PRICE4,
            trade_price_raw=1_870_000, trade_size=100, exchange_ts_ms=60_500,
        )
    )
    assert tr_late is not None
    evs_late = broker.publish_tick(tr_late)
    gw0.poll_client("fast_client", max_frames=50)
    corr_1s = [
        e for e in evs_late if e.event_type == EventType.CANDLE and e.interval_sec == 1 and e.candle_data and e.candle_data[8]
    ]
    assert len(corr_1s) == 1
    assert corr_1s[0].candle_data is not None and corr_1s[0].candle_data[2] == 1_870_000
    # Close remains 1_860_000 because late trade ts (60_500) < last_trade_ts_in_bar (60_800)!
    assert corr_1s[0].candle_data[4] == 1_860_000

    # 5. Slow-client eviction when non-conflated TRADE/CANDLE queue exceeds max_non_conflated=10
    gw0.poll_client("fast_client", max_frames=200)
    gw0.poll_client("slow_client", max_frames=200)
    for k in range(15):
        tr_burst = normalizer.normalize(
            RawFeedTick(
                exchange="NASDAQ", line_id="A", exchange_seq=200 + k, symbol="AAPL",
                kind=TickKind.TRADE, encoding=PriceEncoding.PRICE4,
                trade_price_raw=1_855_000 + k, trade_size=10, exchange_ts_ms=62_000 + k * 10,
            )
        )
        assert tr_burst is not None
        broker.publish_tick(tr_burst)
        gw0.poll_client("fast_client", max_frames=100)  # Fast client keeps up

    assert "slow_client" in gw0.evicted_clients
    try:
        gw0.poll_client("slow_client")
        assert False, "Expected evicted slow_client error"
    except MarketDataError:
        pass

    # Unsubscribe fast_client from AAPL -> upstream refcount drops to 0
    gw0.unsubscribe("fast_client", "AAPL")
    assert gw0.is_watching_upstream("AAPL") is False

    # 6. Snapshot + Delta Sequence Recovery (NVDA)
    gw1.subscribe("pro_client", "NVDA")
    client_sync = ClientSyncSession("NVDA")

    # Apply seq 1 and 2 cleanly
    for i in range(2):
        t = normalizer.normalize(
            RawFeedTick(
                exchange="NASDAQ", line_id="A", exchange_seq=1 + i, symbol="NVDA",
                kind=TickKind.QUOTE, encoding=PriceEncoding.CENTS,
                bid_raw=14000 + i, ask_raw=14005 + i, exchange_ts_ms=70_000 + i,
            )
        )
        assert t is not None
        broker.publish_tick(t)
    for frame in gw1.poll_client("pro_client"):
        assert client_sync.on_ws_message(frame) is True
    assert client_sync.last_seq == 2

    # Simulate dropped network frames for seq 3 and 4 (client never receives them over WS)
    for i in range(2, 4):
        t = normalizer.normalize(
            RawFeedTick(
                exchange="NASDAQ", line_id="A", exchange_seq=1 + i, symbol="NVDA",
                kind=TickKind.QUOTE, encoding=PriceEncoding.CENTS,
                bid_raw=14000 + i, ask_raw=14005 + i, exchange_ts_ms=70_000 + i,
            )
        )
        assert t is not None
        broker.publish_tick(t)
    _ = gw1.poll_client("pro_client")  # Drop seq 3..4 in transit

    # Snapshot captured at seq 4, while live seq 5 arrives during recovery!
    snap_at_4 = broker.get_snapshot("NVDA")
    assert snap_at_4.snapshot_seq == 4

    t5 = normalizer.normalize(
        RawFeedTick(
            exchange="NASDAQ", line_id="A", exchange_seq=5, symbol="NVDA",
            kind=TickKind.QUOTE, encoding=PriceEncoding.CENTS,
            bid_raw=14099, ask_raw=14100, exchange_ts_ms=70_010,
        )
    )
    assert t5 is not None
    broker.publish_tick(t5)
    for frame in gw1.poll_client("pro_client"):
        gap_ok = client_sync.on_ws_message(frame)
        assert gap_ok is False  # Detected seq 5 != 2 + 1!

    assert client_sync.in_recovery is True
    client_sync.reconcile_snapshot(snap_at_4)
    assert client_sync.in_recovery is False
    assert client_sync.last_seq == 5
    assert client_sync.bid_ticks == 1_409_900
    assert client_sync.gap_recoveries == 1

    # 7. Concurrent multi-threaded tick ingestion + WebSocket polling
    gw1.subscribe("pro_client", "MSFT")
    errors: List[Exception] = []

    def publisher_worker(start_seq: int) -> None:
        try:
            for j in range(40):
                nt = normalizer.normalize(
                    RawFeedTick(
                        exchange="NYSE",
                        line_id="A",
                        exchange_seq=start_seq + j,
                        symbol="MSFT",
                        kind=TickKind.QUOTE,
                        encoding=PriceEncoding.CENTS,
                        bid_raw=42000 + j,
                        ask_raw=42005 + j,
                        exchange_ts_ms=80_000 + j,
                    )
                )
                if nt is not None:
                    broker.publish_tick(nt)
        except Exception as exc:
            errors.append(exc)

    def consumer_worker() -> None:
        try:
            for _ in range(30):
                gw1.poll_client("pro_client", max_frames=50)
        except Exception as exc:
            errors.append(exc)

    t_pub1 = threading.Thread(target=publisher_worker, args=(1,))
    t_pub2 = threading.Thread(target=publisher_worker, args=(100,))
    t_con = threading.Thread(target=consumer_worker)
    t_pub1.start()
    t_pub2.start()
    t_con.start()
    t_pub1.join()
    t_pub2.join()
    t_con.join()
    assert not errors, f"Concurrent errors: {errors}"

    print("All Real-Time Stock Price System LLD tests passed!")


if __name__ == "__main__":
    run_tests()
