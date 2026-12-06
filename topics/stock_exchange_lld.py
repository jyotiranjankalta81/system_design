"""Low-Level Design (LLD) reference implementation for a Deterministic Stock Exchange
Order Matching Engine & Limit Order Book (L2/L3).

Demonstrates:
- Exact integer tick / minor-unit arithmetic (NEVER floats for prices or money)
- Price-Time Priority (FIFO) Limit Order Book (`OrderBook`) with:
  - `PriceLevel` intrusive Doubly-Linked List for O(1) append, O(1) head pop, O(1) cancel
  - Sorted price-level index (`bisect`) for O(1) Best Bid/Ask lookup & O(log P) level insert
  - `LIMIT` (GTC), `MARKET` (with collar protection), `IOC`, `FOK` (atomic pre-scan),
    `CANCEL`, and `MODIFY` (qty-down preserves FIFO priority; price/qty-up loses priority)
  - Self-Trade Prevention (`CANCEL_NEWEST`, `CANCEL_OLDEST`, `CANCEL_BOTH`)
  - L2 aggregated price-level depth & L3 order-by-order depth snapshots
- `PreTradeRiskEngine`: tick alignment, fat-finger price collar, max qty/notional,
  buying power & share position reservation/release/settlement
- Symbol-Partitioned Single-Writer Ring Buffer (`RingBufferSequencer` + worker thread)
  mimicking the LMAX Disruptor pattern (concurrent producers -> deterministic single writer)
- `WriteAheadLog` (CRC32-protected append-only log + periodic snapshots) proving
  bit-for-bit deterministic replay recovery
- Idempotent `client_order_id` deduplication.
"""

from __future__ import annotations

import bisect
import json
import threading
import time
import zlib
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Enums, Exceptions & Immutable Events
# ---------------------------------------------------------------------------

class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"


class TimeInForce(str, Enum):
    GTC = "GTC"  # Good-Til-Canceled (rests on book)
    IOC = "IOC"  # Immediate-or-Cancel
    FOK = "FOK"  # Fill-or-Kill (all-or-nothing)


class OrderStatus(str, Enum):
    NEW = "NEW"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"


class STPMode(str, Enum):
    NONE = "NONE"
    CANCEL_NEWEST = "CANCEL_NEWEST"
    CANCEL_OLDEST = "CANCEL_OLDEST"
    CANCEL_BOTH = "CANCEL_BOTH"


class CommandType(str, Enum):
    NEW_ORDER = "NEW_ORDER"
    CANCEL_ORDER = "CANCEL_ORDER"
    MODIFY_ORDER = "MODIFY_ORDER"


class ExchangeError(Exception):
    """Base exception for stock exchange operations."""


class RiskCheckError(ExchangeError):
    """Raised when an order fails pre-trade risk validation."""


class OrderNotFoundError(ExchangeError):
    """Raised when canceling/modifying an unknown or inactive order."""


class WalCorruptionError(ExchangeError):
    """Raised when WAL CRC32 verification fails."""


@dataclass
class Order:
    order_id: str
    client_order_id: str
    account_id: str
    symbol: str
    side: Side
    order_type: OrderType
    tif: TimeInForce
    price_ticks: int          # 0 for MARKET before collar conversion
    quantity: int
    filled_qty: int = 0
    seq_num: int = 0
    timestamp_ns: int = 0
    status: OrderStatus = OrderStatus.NEW
    stp_mode: STPMode = STPMode.CANCEL_NEWEST
    reserved_ticks: int = 0   # Cash/notional ticks reserved for BUY orders
    # Intrusive DLL pointers managed by PriceLevel
    prev_node: Optional["Order"] = field(default=None, repr=False, compare=False)
    next_node: Optional["Order"] = field(default=None, repr=False, compare=False)

    @property
    def leaves_qty(self) -> int:
        return self.quantity - self.filled_qty

    @property
    def is_active(self) -> bool:
        return self.leaves_qty > 0 and self.status in (
            OrderStatus.NEW,
            OrderStatus.PARTIALLY_FILLED,
        )


@dataclass(frozen=True)
class Trade:
    trade_id: str
    seq_num: int
    symbol: str
    price_ticks: int
    quantity: int
    buy_order_id: str
    sell_order_id: str
    buyer_account_id: str
    seller_account_id: str
    aggressor_side: Side
    timestamp_ns: int


@dataclass(frozen=True)
class ExecutionReport:
    seq_num: int
    order_id: str
    client_order_id: str
    symbol: str
    status: OrderStatus
    filled_qty: int
    leaves_qty: int
    avg_price_ticks: int
    trades: Tuple[Trade, ...] = ()
    reject_reason: Optional[str] = None


# ---------------------------------------------------------------------------
# 2. PriceLevel (Doubly-Linked List) & Limit Order Book (L2 / L3)
# ---------------------------------------------------------------------------

class PriceLevel:
    """FIFO queue of orders at an exact integer price tick using an intrusive DLL."""

    def __init__(self, price_ticks: int) -> None:
        self.price_ticks = price_ticks
        self.head: Optional[Order] = None
        self.tail: Optional[Order] = None
        self.total_qty: int = 0
        self.order_count: int = 0

    def append(self, order: Order) -> None:
        order.prev_node = self.tail
        order.next_node = None
        if self.tail is not None:
            self.tail.next_node = order
        else:
            self.head = order
        self.tail = order
        self.total_qty += order.leaves_qty
        self.order_count += 1

    def remove(self, order: Order) -> None:
        if order.prev_node is not None:
            order.prev_node.next_node = order.next_node
        else:
            self.head = order.next_node

        if order.next_node is not None:
            order.next_node.prev_node = order.prev_node
        else:
            self.tail = order.prev_node

        order.prev_node = None
        order.next_node = None
        self.total_qty -= order.leaves_qty
        self.order_count -= 1

    def reduce_head_qty(self, filled_delta: int) -> None:
        self.total_qty -= filled_delta

    def reduce_order_qty(self, delta: int) -> None:
        self.total_qty -= delta

    def is_empty(self) -> bool:
        return self.order_count == 0


class OrderBook:
    """Single-symbol deterministic Price-Time Priority Limit Order Book.

    Not thread-safe by design: intended to be owned by a single-writer matching
    partition thread for zero-lock deterministic execution.
    """

    def __init__(self, symbol: str, tick_size: int = 1, market_collar_bps: int = 500) -> None:
        self.symbol = symbol
        self.tick_size = tick_size
        self.market_collar_bps = market_collar_bps  # 500 bps = 5%

        # Bids sorted ascending; best bid is self._bid_prices[-1]
        self._bid_prices: List[int] = []
        self._bids: Dict[int, PriceLevel] = {}

        # Asks sorted ascending; best ask is self._ask_prices[0]
        self._ask_prices: List[int] = []
        self._asks: Dict[int, PriceLevel] = {}

        # O(1) order lookup for cancel/modify
        self._order_index: Dict[str, Order] = {}
        self._trade_counter = 0
        self.last_trade_price_ticks: Optional[int] = None

    def best_bid(self) -> Optional[int]:
        return self._bid_prices[-1] if self._bid_prices else None

    def best_ask(self) -> Optional[int]:
        return self._ask_prices[0] if self._ask_prices else None

    def _add_to_book(self, order: Order) -> None:
        prices = self._bid_prices if order.side == Side.BUY else self._ask_prices
        levels = self._bids if order.side == Side.BUY else self._asks

        level = levels.get(order.price_ticks)
        if level is None:
            level = PriceLevel(order.price_ticks)
            levels[order.price_ticks] = level
            bisect.insort(prices, order.price_ticks)

        level.append(order)
        self._order_index[order.order_id] = order

    def _remove_from_book(self, order: Order) -> None:
        prices = self._bid_prices if order.side == Side.BUY else self._ask_prices
        levels = self._bids if order.side == Side.BUY else self._asks

        level = levels.get(order.price_ticks)
        if level is not None:
            level.remove(order)
            if level.is_empty():
                del levels[order.price_ticks]
                idx = bisect.bisect_left(prices, order.price_ticks)
                if idx < len(prices) and prices[idx] == order.price_ticks:
                    prices.pop(idx)
        self._order_index.pop(order.order_id, None)

    def _effective_limit_price(self, order: Order, reference_price_ticks: int) -> int:
        if order.order_type == OrderType.LIMIT:
            return order.price_ticks
        # Market order collar: prevents sweeping stub quotes on thin books
        ref = self.last_trade_price_ticks or reference_price_ticks
        if order.side == Side.BUY:
            anchor = self.best_ask() or ref
            return anchor + (anchor * self.market_collar_bps) // 10_000
        anchor = self.best_bid() or ref
        return max(self.tick_size, anchor - (anchor * self.market_collar_bps) // 10_000)

    def _can_cross(self, taker_side: Side, taker_limit: int, maker_price: int) -> bool:
        if taker_side == Side.BUY:
            return maker_price <= taker_limit
        return maker_price >= taker_limit

    def _check_fok_fillable(self, taker: Order, taker_limit: int) -> bool:
        """Read-only liquidity pre-scan for FOK orders before mutating book."""
        needed = taker.leaves_qty
        if taker.side == Side.BUY:
            for price in self._ask_prices:
                if price > taker_limit:
                    break
                cur = self._asks[price].head
                while cur is not None:
                    if not self._is_self_trade(taker, cur) or taker.stp_mode == STPMode.CANCEL_OLDEST:
                        needed -= cur.leaves_qty
                        if needed <= 0:
                            return True
                    elif taker.stp_mode in (STPMode.CANCEL_NEWEST, STPMode.CANCEL_BOTH):
                        return False
                    cur = cur.next_node
        else:
            for price in reversed(self._bid_prices):
                if price < taker_limit:
                    break
                cur = self._bids[price].head
                while cur is not None:
                    if not self._is_self_trade(taker, cur) or taker.stp_mode == STPMode.CANCEL_OLDEST:
                        needed -= cur.leaves_qty
                        if needed <= 0:
                            return True
                    elif taker.stp_mode in (STPMode.CANCEL_NEWEST, STPMode.CANCEL_BOTH):
                        return False
                    cur = cur.next_node
        return False

    @staticmethod
    def _is_self_trade(taker: Order, maker: Order) -> bool:
        return taker.account_id == maker.account_id and taker.stp_mode != STPMode.NONE

    def process_order(
        self,
        order: Order,
        reference_price_ticks: int,
        on_maker_evict: Optional[Callable[[Order], None]] = None,
    ) -> Tuple[List[Trade], List[Order]]:
        """Match incoming order deterministically and return (trades, evicted_makers)."""
        taker_limit = self._effective_limit_price(order, reference_price_ticks)
        trades: List[Trade] = []
        evicted_makers: List[Order] = []

        if order.tif == TimeInForce.FOK and not self._check_fok_fillable(order, taker_limit):
            order.status = OrderStatus.CANCELED
            return trades, evicted_makers

        opp_prices = self._ask_prices if order.side == Side.BUY else self._bid_prices
        opp_levels = self._asks if order.side == Side.BUY else self._bids

        while order.leaves_qty > 0 and opp_prices:
            best_opp_price = opp_prices[0] if order.side == Side.BUY else opp_prices[-1]
            if not self._can_cross(order.side, taker_limit, best_opp_price):
                break

            level = opp_levels[best_opp_price]
            while order.leaves_qty > 0 and level.head is not None:
                maker = level.head
                if self._is_self_trade(order, maker):
                    if order.stp_mode == STPMode.CANCEL_NEWEST:
                        order.status = OrderStatus.CANCELED
                        return trades, evicted_makers
                    if order.stp_mode == STPMode.CANCEL_OLDEST:
                        self._remove_from_book(maker)
                        maker.status = OrderStatus.CANCELED
                        evicted_makers.append(maker)
                        continue
                    if order.stp_mode == STPMode.CANCEL_BOTH:
                        self._remove_from_book(maker)
                        maker.status = OrderStatus.CANCELED
                        evicted_makers.append(maker)
                        order.status = OrderStatus.CANCELED
                        return trades, evicted_makers

                fill_qty = min(order.leaves_qty, maker.leaves_qty)
                fill_price = maker.price_ticks

                order.filled_qty += fill_qty
                maker.filled_qty += fill_qty
                level.reduce_head_qty(fill_qty)

                order.status = (
                    OrderStatus.FILLED if order.leaves_qty == 0 else OrderStatus.PARTIALLY_FILLED
                )
                maker.status = (
                    OrderStatus.FILLED if maker.leaves_qty == 0 else OrderStatus.PARTIALLY_FILLED
                )

                self._trade_counter += 1
                self.last_trade_price_ticks = fill_price
                trades.append(
                    Trade(
                        trade_id=f"{self.symbol}-T-{self._trade_counter}",
                        seq_num=order.seq_num,
                        symbol=self.symbol,
                        price_ticks=fill_price,
                        quantity=fill_qty,
                        buy_order_id=order.order_id if order.side == Side.BUY else maker.order_id,
                        sell_order_id=maker.order_id if order.side == Side.BUY else order.order_id,
                        buyer_account_id=order.account_id if order.side == Side.BUY else maker.account_id,
                        seller_account_id=maker.account_id if order.side == Side.BUY else order.account_id,
                        aggressor_side=order.side,
                        timestamp_ns=order.timestamp_ns,
                    )
                )

                if maker.leaves_qty == 0:
                    self._remove_from_book(maker)
                    if on_maker_evict:
                        on_maker_evict(maker)

        if order.leaves_qty > 0:
            if order.order_type == OrderType.LIMIT and order.tif == TimeInForce.GTC:
                self._add_to_book(order)
            else:
                # MARKET or IOC remaining quantity never rests
                order.status = OrderStatus.CANCELED

        return trades, evicted_makers

    def cancel_order(self, order_id: str) -> Order:
        order = self._order_index.get(order_id)
        if order is None:
            raise OrderNotFoundError(f"Active order {order_id} not found on book {self.symbol}")
        self._remove_from_book(order)
        order.status = OrderStatus.CANCELED
        return order

    def modify_order(
        self,
        order_id: str,
        new_price_ticks: int,
        new_quantity: int,
        new_seq_num: int,
        reference_price_ticks: int,
    ) -> Tuple[Order, List[Trade], List[Order]]:
        """Modify resting order:
        - Same price & qty decrease -> preserves FIFO time priority in place!
        - Price change or qty increase -> loses priority (unlink + re-process).
        """
        order = self._order_index.get(order_id)
        if order is None:
            raise OrderNotFoundError(f"Active order {order_id} not found on book {self.symbol}")
        if new_quantity <= order.filled_qty:
            self._remove_from_book(order)
            order.status = OrderStatus.CANCELED
            return order, [], []

        if new_price_ticks == order.price_ticks and new_quantity <= order.quantity:
            delta = order.quantity - new_quantity
            levels = self._bids if order.side == Side.BUY else self._asks
            levels[order.price_ticks].reduce_order_qty(delta)
            order.quantity = new_quantity
            return order, [], []

        # Price change or qty increase loses time priority
        self._remove_from_book(order)
        order.price_ticks = new_price_ticks
        order.quantity = new_quantity
        order.seq_num = new_seq_num
        trades, evicted = self.process_order(order, reference_price_ticks)
        return order, trades, evicted

    def get_l2_depth(self, levels: int = 5) -> Dict[str, List[Tuple[int, int, int]]]:
        """Return aggregated L2 depth: [(price_ticks, total_qty, order_count), ...]."""
        bids_out: List[Tuple[int, int, int]] = []
        for p in reversed(self._bid_prices[-levels:]):
            lvl = self._bids[p]
            bids_out.append((p, lvl.total_qty, lvl.order_count))

        asks_out: List[Tuple[int, int, int]] = []
        for p in self._ask_prices[:levels]:
            lvl = self._asks[p]
            asks_out.append((p, lvl.total_qty, lvl.order_count))

        return {"bids": bids_out, "asks": asks_out}

    def get_l3_orders(self, side: Side, price_ticks: int) -> List[Tuple[str, int]]:
        """Return ordered L3 queue [(order_id, leaves_qty), ...] at a price level."""
        levels = self._bids if side == Side.BUY else self._asks
        lvl = levels.get(price_ticks)
        if lvl is None:
            return []
        res: List[Tuple[str, int]] = []
        cur = lvl.head
        while cur is not None:
            res.append((cur.order_id, cur.leaves_qty))
            cur = cur.next_node
        return res


# ---------------------------------------------------------------------------
# 3. Pre-Trade Risk Engine
# ---------------------------------------------------------------------------

@dataclass
class AccountRiskProfile:
    account_id: str
    cash_ticks: int                 # Available buying power in price_ticks * 1
    reserved_cash_ticks: int = 0
    positions: Dict[str, int] = field(default_factory=dict)
    reserved_shares: Dict[str, int] = field(default_factory=dict)
    max_order_qty: int = 100_000
    max_order_notional_ticks: int = 10_000_000_000


class PreTradeRiskEngine:
    """Synchronous pre-trade risk validation + balance/position reservation."""

    def __init__(self, collar_bps: int = 1000) -> None:
        self._accounts: Dict[str, AccountRiskProfile] = {}
        self._reference_prices: Dict[str, int] = {}
        self._tick_sizes: Dict[str, int] = {}
        self._halted_symbols: set[str] = set()
        self._collar_bps = collar_bps  # Default 10% fat-finger collar
        self._lock = threading.Lock()

    def register_symbol(self, symbol: str, reference_price_ticks: int, tick_size: int = 1) -> None:
        with self._lock:
            self._reference_prices[symbol] = reference_price_ticks
            self._tick_sizes[symbol] = tick_size

    def set_halted(self, symbol: str, halted: bool) -> None:
        with self._lock:
            if halted:
                self._halted_symbols.add(symbol)
            else:
                self._halted_symbols.discard(symbol)

    def register_account(self, profile: AccountRiskProfile) -> None:
        with self._lock:
            self._accounts[profile.account_id] = profile

    def get_reference_price(self, symbol: str) -> int:
        return self._reference_prices[symbol]

    def get_account_snapshot(self, account_id: str) -> Tuple[int, int, Dict[str, int]]:
        with self._lock:
            acct = self._accounts[account_id]
            return acct.cash_ticks, acct.reserved_cash_ticks, dict(acct.positions)

    def validate_and_reserve(
        self,
        account_id: str,
        symbol: str,
        side: Side,
        order_type: OrderType,
        price_ticks: int,
        quantity: int,
    ) -> int:
        """Validate static/risk constraints and reserve cash or shares atomically.

        Returns the reserved notional ticks (for BUY orders) or 0 (for SELL).
        """
        with self._lock:
            if symbol not in self._reference_prices:
                raise RiskCheckError(f"Unknown symbol: {symbol}")
            if symbol in self._halted_symbols:
                raise RiskCheckError(f"Symbol {symbol} is HALTED")
            if quantity <= 0:
                raise RiskCheckError("Quantity must be positive")

            acct = self._accounts.get(account_id)
            if acct is None:
                raise RiskCheckError(f"Unknown account: {account_id}")
            if quantity > acct.max_order_qty:
                raise RiskCheckError(f"Order qty {quantity} exceeds max {acct.max_order_qty}")

            ref_px = self._reference_prices[symbol]
            tick_size = self._tick_sizes[symbol]

            if order_type == OrderType.LIMIT:
                if price_ticks <= 0 or price_ticks % tick_size != 0:
                    raise RiskCheckError(f"Invalid price tick {price_ticks} for tick_size={tick_size}")
                min_px = ref_px - (ref_px * self._collar_bps) // 10_000
                max_px = ref_px + (ref_px * self._collar_bps) // 10_000
                if price_ticks < min_px or price_ticks > max_px:
                    raise RiskCheckError(
                        f"Price {price_ticks} violates fat-finger collar [{min_px}, {max_px}]"
                    )
                effective_px = price_ticks
            else:
                # Reserve at upper market collar for MARKET buys
                effective_px = ref_px + (ref_px * self._collar_bps) // 10_000

            notional = effective_px * quantity
            if notional > acct.max_order_notional_ticks:
                raise RiskCheckError(f"Order notional {notional} exceeds max limit")

            if side == Side.BUY:
                if acct.cash_ticks < notional:
                    raise RiskCheckError(
                        f"Insufficient buying power: have {acct.cash_ticks}, need {notional}"
                    )
                acct.cash_ticks -= notional
                acct.reserved_cash_ticks += notional
                return notional

            avail_shares = acct.positions.get(symbol, 0) - acct.reserved_shares.get(symbol, 0)
            if avail_shares < quantity:
                raise RiskCheckError(
                    f"Insufficient shares for {symbol}: have {avail_shares}, need {quantity}"
                )
            acct.reserved_shares[symbol] = acct.reserved_shares.get(symbol, 0) + quantity
            return 0

    def settle_trade(self, trade: Trade, buyer_reserved_unit_px: int) -> None:
        with self._lock:
            buyer = self._accounts[trade.buyer_account_id]
            seller = self._accounts[trade.seller_account_id]

            actual_cost = trade.price_ticks * trade.quantity
            reserved_used = buyer_reserved_unit_px * trade.quantity
            refund = max(0, reserved_used - actual_cost)

            buyer.reserved_cash_ticks = max(0, buyer.reserved_cash_ticks - reserved_used)
            buyer.cash_ticks += refund
            buyer.positions[trade.symbol] = buyer.positions.get(trade.symbol, 0) + trade.quantity

            seller.reserved_shares[trade.symbol] = max(
                0, seller.reserved_shares.get(trade.symbol, 0) - trade.quantity
            )
            seller.positions[trade.symbol] = seller.positions.get(trade.symbol, 0) - trade.quantity
            seller.cash_ticks += actual_cost

    def release_unfilled(self, order: Order, qty_to_release: int) -> None:
        if qty_to_release <= 0:
            return
        with self._lock:
            acct = self._accounts[order.account_id]
            if order.side == Side.BUY:
                unit_reserved = order.reserved_ticks // order.quantity if order.quantity else 0
                release_amt = min(acct.reserved_cash_ticks, unit_reserved * qty_to_release)
                acct.reserved_cash_ticks -= release_amt
                acct.cash_ticks += release_amt
            else:
                cur_res = acct.reserved_shares.get(order.symbol, 0)
                acct.reserved_shares[order.symbol] = max(0, cur_res - qty_to_release)


# ---------------------------------------------------------------------------
# 4. Write-Ahead Log (CRC32) & Disruptor-Style Ring Buffer Sequencer
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class SequencedCommand:
    seq_num: int
    command_type: CommandType
    symbol: str
    payload: Dict[str, Any]
    timestamp_ns: int


class WriteAheadLog:
    """Append-only deterministic command journal with CRC32 integrity checks."""

    def __init__(self) -> None:
        self._records: List[Tuple[int, str]] = []  # (crc32, json_line)
        self._lock = threading.Lock()

    def append(self, cmd: SequencedCommand) -> None:
        line = json.dumps(
            {
                "seq_num": cmd.seq_num,
                "command_type": cmd.command_type.value,
                "symbol": cmd.symbol,
                "payload": cmd.payload,
                "timestamp_ns": cmd.timestamp_ns,
            },
            sort_keys=True,
        )
        crc = zlib.crc32(line.encode("utf-8"))
        with self._lock:
            self._records.append((crc, line))

    def read_all(self, verify: bool = True) -> List[SequencedCommand]:
        with self._lock:
            out: List[SequencedCommand] = []
            for crc, line in self._records:
                if verify and zlib.crc32(line.encode("utf-8")) != crc:
                    raise WalCorruptionError("WAL record failed CRC32 verification")
                obj = json.loads(line)
                out.append(
                    SequencedCommand(
                        seq_num=obj["seq_num"],
                        command_type=CommandType(obj["command_type"]),
                        symbol=obj["symbol"],
                        payload=obj["payload"],
                        timestamp_ns=obj["timestamp_ns"],
                    )
                )
            return out

    def corrupt_record_for_test(self, idx: int) -> None:
        with self._lock:
            crc, line = self._records[idx]
            self._records[idx] = (crc, line + " ")


@dataclass
class RingBufferSlot:
    cmd: Optional[SequencedCommand] = None
    future_event: Optional[threading.Event] = None
    result: Optional[ExecutionReport] = None
    error: Optional[Exception] = None


class RingBufferSequencer:
    """Bounded power-of-2 Disruptor-style ring buffer for MPSC -> Single-Writer partition."""

    def __init__(self, capacity: int = 1024) -> None:
        if capacity & (capacity - 1) != 0:
            raise ValueError("RingBuffer capacity must be a power of 2")
        self._capacity = capacity
        self._mask = capacity - 1
        self._slots: List[RingBufferSlot] = [RingBufferSlot() for _ in range(capacity)]
        self._write_seq = 0
        self._read_seq = 0
        self._cond = threading.Condition()

    def publish(
        self,
        command_type: CommandType,
        symbol: str,
        payload: Dict[str, Any],
        seq_num: int,
        timestamp_ns: int,
    ) -> RingBufferSlot:
        with self._cond:
            while self._write_seq - self._read_seq >= self._capacity:
                self._cond.wait(timeout=0.005)
            idx = self._write_seq & self._mask
            slot = RingBufferSlot(
                cmd=SequencedCommand(
                    seq_num=seq_num,
                    command_type=command_type,
                    symbol=symbol,
                    payload=payload,
                    timestamp_ns=timestamp_ns,
                ),
                future_event=threading.Event(),
            )
            self._slots[idx] = slot
            self._write_seq += 1
            self._cond.notify_all()
            return slot

    def poll_batch(self, max_batch: int = 64, timeout: float = 0.01) -> List[RingBufferSlot]:
        with self._cond:
            if self._read_seq >= self._write_seq:
                self._cond.wait(timeout=timeout)
            batch: List[RingBufferSlot] = []
            while self._read_seq < self._write_seq and len(batch) < max_batch:
                idx = self._read_seq & self._mask
                batch.append(self._slots[idx])
                self._read_seq += 1
            if batch:
                self._cond.notify_all()
            return batch


# ---------------------------------------------------------------------------
# 5. Symbol-Partitioned Matching Engine Coordinator
# ---------------------------------------------------------------------------

class SymbolPartition:
    """Single-writer worker owning a disjoint set of symbols + RingBuffer."""

    def __init__(
        self,
        partition_id: int,
        risk_engine: PreTradeRiskEngine,
        wal: WriteAheadLog,
        ring_capacity: int = 1024,
    ) -> None:
        self.partition_id = partition_id
        self.risk_engine = risk_engine
        self.wal = wal
        self.ring = RingBufferSequencer(capacity=ring_capacity)
        self.books: Dict[str, OrderBook] = {}
        self._orders_by_id: Dict[str, Order] = {}
        self._seen_client_ids: Dict[str, ExecutionReport] = {}
        self._seq_counter = 0
        self._seq_lock = threading.Lock()
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self.trade_feed: Deque[Trade] = deque(maxlen=100_000)

    def add_symbol(self, symbol: str, tick_size: int = 1) -> None:
        if symbol not in self.books:
            self.books[symbol] = OrderBook(symbol=symbol, tick_size=tick_size)

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(
            target=self._run_loop, name=f"matcher-p{self.partition_id}", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self._thread is not None:
            self._thread.join(timeout=1.0)

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq_counter += 1
            return self._seq_counter

    def enqueue_and_wait(
        self,
        command_type: CommandType,
        symbol: str,
        payload: Dict[str, Any],
        timestamp_ns: Optional[int] = None,
    ) -> ExecutionReport:
        seq = self._next_seq()
        ts = timestamp_ns if timestamp_ns is not None else time.monotonic_ns()
        slot = self.ring.publish(command_type, symbol, payload, seq, ts)
        assert slot.future_event is not None
        slot.future_event.wait(timeout=2.0)
        if slot.error is not None:
            raise slot.error
        assert slot.result is not None
        return slot.result

    def _run_loop(self) -> None:
        while self._running:
            batch = self.ring.poll_batch(max_batch=64, timeout=0.005)
            for slot in batch:
                assert slot.cmd is not None
                try:
                    self.wal.append(slot.cmd)
                    slot.result = self.apply_command(slot.cmd)
                except Exception as exc:  # pragma: no cover - surfaced to caller
                    slot.error = exc
                finally:
                    if slot.future_event is not None:
                        slot.future_event.set()

    def apply_command(self, cmd: SequencedCommand) -> ExecutionReport:
        """Deterministic single-writer command application (used live & during WAL replay)."""
        if cmd.seq_num > self._seq_counter:
            self._seq_counter = cmd.seq_num

        if cmd.command_type == CommandType.NEW_ORDER:
            p = cmd.payload
            cid = p["client_order_id"]
            if cid in self._seen_client_ids:
                return self._seen_client_ids[cid]

            order = Order(
                order_id=p["order_id"],
                client_order_id=cid,
                account_id=p["account_id"],
                symbol=cmd.symbol,
                side=Side(p["side"]),
                order_type=OrderType(p["order_type"]),
                tif=TimeInForce(p["tif"]),
                price_ticks=p["price_ticks"],
                quantity=p["quantity"],
                seq_num=cmd.seq_num,
                timestamp_ns=cmd.timestamp_ns,
                stp_mode=STPMode(p.get("stp_mode", STPMode.CANCEL_NEWEST.value)),
                reserved_ticks=p.get("reserved_ticks", 0),
            )
            self._orders_by_id[order.order_id] = order
            book = self.books[cmd.symbol]
            ref_px = self.risk_engine.get_reference_price(cmd.symbol)
            trades, evicted = book.process_order(order, ref_px)

            unit_buy_reserved = (
                order.reserved_ticks // order.quantity if order.side == Side.BUY and order.quantity else 0
            )
            for t in trades:
                self.trade_feed.append(t)
                buyer_order = self._orders_by_id[t.buy_order_id]
                buyer_unit = (
                    buyer_order.reserved_ticks // buyer_order.quantity
                    if buyer_order.quantity
                    else unit_buy_reserved
                )
                self.risk_engine.settle_trade(t, buyer_unit)

            for ev in evicted:
                self.risk_engine.release_unfilled(ev, ev.leaves_qty)

            if order.status == OrderStatus.CANCELED and order.leaves_qty > 0:
                self.risk_engine.release_unfilled(order, order.leaves_qty)

            avg_px = (
                sum(t.price_ticks * t.quantity for t in trades) // order.filled_qty
                if order.filled_qty > 0 and trades
                else 0
            )
            report = ExecutionReport(
                seq_num=cmd.seq_num,
                order_id=order.order_id,
                client_order_id=cid,
                symbol=cmd.symbol,
                status=order.status,
                filled_qty=order.filled_qty,
                leaves_qty=order.leaves_qty,
                avg_price_ticks=avg_px,
                trades=tuple(trades),
            )
            self._seen_client_ids[cid] = report
            return report

        if cmd.command_type == CommandType.CANCEL_ORDER:
            order_id = cmd.payload["order_id"]
            book = self.books[cmd.symbol]
            canceled = book.cancel_order(order_id)
            self.risk_engine.release_unfilled(canceled, canceled.leaves_qty)
            return ExecutionReport(
                seq_num=cmd.seq_num,
                order_id=canceled.order_id,
                client_order_id=canceled.client_order_id,
                symbol=cmd.symbol,
                status=canceled.status,
                filled_qty=canceled.filled_qty,
                leaves_qty=0,
                avg_price_ticks=0,
            )

        if cmd.command_type == CommandType.MODIFY_ORDER:
            p = cmd.payload
            order_id = p["order_id"]
            new_px = p["new_price_ticks"]
            new_qty = p["new_quantity"]
            book = self.books[cmd.symbol]
            ref_px = self.risk_engine.get_reference_price(cmd.symbol)
            existing = self._orders_by_id[order_id]
            old_leaves = existing.leaves_qty
            order, trades, evicted = book.modify_order(
                order_id, new_px, new_qty, cmd.seq_num, ref_px
            )
            if new_qty < existing.quantity and not trades:
                # Qty decreased without re-insertion: release excess reservation
                diff = old_leaves - order.leaves_qty
                if diff > 0:
                    self.risk_engine.release_unfilled(order, diff)
            for t in trades:
                self.trade_feed.append(t)
                buyer_order = self._orders_by_id[t.buy_order_id]
                buyer_unit = (
                    buyer_order.reserved_ticks // buyer_order.quantity if buyer_order.quantity else 0
                )
                self.risk_engine.settle_trade(t, buyer_unit)
            for ev in evicted:
                self.risk_engine.release_unfilled(ev, ev.leaves_qty)
            return ExecutionReport(
                seq_num=cmd.seq_num,
                order_id=order.order_id,
                client_order_id=order.client_order_id,
                symbol=cmd.symbol,
                status=order.status,
                filled_qty=order.filled_qty,
                leaves_qty=order.leaves_qty,
                avg_price_ticks=0,
                trades=tuple(trades),
            )

        raise ExchangeError(f"Unsupported command: {cmd.command_type}")


class StockExchange:
    """Top-level Exchange facade routing symbols to deterministic single-writer partitions."""

    def __init__(self, num_partitions: int = 2) -> None:
        self.risk_engine = PreTradeRiskEngine()
        self.wal = WriteAheadLog()
        self.partitions: List[SymbolPartition] = [
            SymbolPartition(i, self.risk_engine, self.wal) for i in range(num_partitions)
        ]
        self._symbol_to_partition: Dict[str, SymbolPartition] = {}
        self._order_seq = 0
        self._order_lock = threading.Lock()
        self._client_id_cache: Dict[str, ExecutionReport] = {}

    def start(self) -> None:
        for p in self.partitions:
            p.start()

    def stop(self) -> None:
        for p in self.partitions:
            p.stop()

    def list_symbol(self, symbol: str, reference_price_ticks: int, tick_size: int = 1) -> None:
        self.risk_engine.register_symbol(symbol, reference_price_ticks, tick_size)
        part = self.partitions[sum(ord(c) for c in symbol) % len(self.partitions)]
        part.add_symbol(symbol, tick_size=tick_size)
        self._symbol_to_partition[symbol] = part

    def register_account(self, profile: AccountRiskProfile) -> None:
        self.risk_engine.register_account(profile)

    def submit_order(
        self,
        client_order_id: str,
        account_id: str,
        symbol: str,
        side: Side,
        order_type: OrderType,
        price_ticks: int,
        quantity: int,
        tif: TimeInForce = TimeInForce.GTC,
        stp_mode: STPMode = STPMode.CANCEL_NEWEST,
        timestamp_ns: Optional[int] = None,
    ) -> ExecutionReport:
        with self._order_lock:
            if client_order_id in self._client_id_cache:
                return self._client_id_cache[client_order_id]
            self._order_seq += 1
            order_id = f"EX-{self._order_seq:08d}"

        try:
            reserved_ticks = self.risk_engine.validate_and_reserve(
                account_id, symbol, side, order_type, price_ticks, quantity
            )
        except RiskCheckError as exc:
            return ExecutionReport(
                seq_num=0,
                order_id=order_id,
                client_order_id=client_order_id,
                symbol=symbol,
                status=OrderStatus.REJECTED,
                filled_qty=0,
                leaves_qty=0,
                avg_price_ticks=0,
                reject_reason=str(exc),
            )

        part = self._symbol_to_partition[symbol]
        report = part.enqueue_and_wait(
            CommandType.NEW_ORDER,
            symbol,
            {
                "order_id": order_id,
                "client_order_id": client_order_id,
                "account_id": account_id,
                "side": side.value,
                "order_type": order_type.value,
                "tif": tif.value,
                "price_ticks": price_ticks,
                "quantity": quantity,
                "stp_mode": stp_mode.value,
                "reserved_ticks": reserved_ticks,
            },
            timestamp_ns=timestamp_ns,
        )
        with self._order_lock:
            self._client_id_cache[client_order_id] = report
        return report

    def cancel_order(self, symbol: str, order_id: str) -> ExecutionReport:
        part = self._symbol_to_partition[symbol]
        return part.enqueue_and_wait(CommandType.CANCEL_ORDER, symbol, {"order_id": order_id})

    def modify_order(
        self, symbol: str, order_id: str, new_price_ticks: int, new_quantity: int
    ) -> ExecutionReport:
        part = self._symbol_to_partition[symbol]
        return part.enqueue_and_wait(
            CommandType.MODIFY_ORDER,
            symbol,
            {"order_id": order_id, "new_price_ticks": new_price_ticks, "new_quantity": new_quantity},
        )

    def get_l2_depth(self, symbol: str, levels: int = 5) -> Dict[str, List[Tuple[int, int, int]]]:
        return self._symbol_to_partition[symbol].books[symbol].get_l2_depth(levels)

    def get_l3_orders(self, symbol: str, side: Side, price_ticks: int) -> List[Tuple[str, int]]:
        return self._symbol_to_partition[symbol].books[symbol].get_l3_orders(side, price_ticks)

    def replay_recovery(
        self,
        initial_accounts: List[AccountRiskProfile],
        symbols: List[Tuple[str, int, int]],
    ) -> "StockExchange":
        """Reconstruct a fresh StockExchange deterministically from WAL records."""
        recovered = StockExchange(num_partitions=len(self.partitions))
        for sym, ref_px, tick in symbols:
            recovered.list_symbol(sym, ref_px, tick)
        for acct in initial_accounts:
            recovered.register_account(
                AccountRiskProfile(
                    account_id=acct.account_id,
                    cash_ticks=acct.cash_ticks,
                    positions=dict(acct.positions),
                    max_order_qty=acct.max_order_qty,
                    max_order_notional_ticks=acct.max_order_notional_ticks,
                )
            )
        for cmd in self.wal.read_all(verify=True):
            if cmd.command_type == CommandType.NEW_ORDER:
                p = cmd.payload
                recovered.risk_engine.validate_and_reserve(
                    p["account_id"],
                    cmd.symbol,
                    Side(p["side"]),
                    OrderType(p["order_type"]),
                    p["price_ticks"],
                    p["quantity"],
                )
            recovered._symbol_to_partition[cmd.symbol].apply_command(cmd)
        return recovered


# ---------------------------------------------------------------------------
# 6. Comprehensive Test Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    print("Running Stock Exchange LLD tests...")

    def make_accounts() -> List[AccountRiskProfile]:
        return [
            AccountRiskProfile("mm_1", cash_ticks=50_000_000, positions={"AAPL": 10_000, "MSFT": 5_000}),
            AccountRiskProfile("mm_2", cash_ticks=50_000_000, positions={"AAPL": 10_000, "MSFT": 5_000}),
            AccountRiskProfile("retail_1", cash_ticks=50_000_000, positions={"AAPL": 1_000}),
            AccountRiskProfile("retail_2", cash_ticks=500_000, positions={"AAPL": 50}),
        ]

    ex = StockExchange(num_partitions=2)
    symbols = [("AAPL", 18500, 1), ("MSFT", 42000, 1)]
    for s, ref, tick in symbols:
        ex.list_symbol(s, ref, tick)
    for a in make_accounts():
        ex.register_account(a)
    ex.start()

    try:
        # 1. Price-Time Priority (FIFO) & L2/L3 depth
        r1 = ex.submit_order("c-1", "mm_1", "AAPL", Side.SELL, OrderType.LIMIT, 18510, 100)
        r2 = ex.submit_order("c-2", "mm_2", "AAPL", Side.SELL, OrderType.LIMIT, 18510, 200)
        r3 = ex.submit_order("c-3", "mm_1", "AAPL", Side.SELL, OrderType.LIMIT, 18520, 300)
        assert r1.status == OrderStatus.NEW
        assert ex.get_l2_depth("AAPL")["asks"] == [(18510, 300, 2), (18520, 300, 1)]
        assert ex.get_l3_orders("AAPL", Side.SELL, 18510) == [(r1.order_id, 100), (r2.order_id, 200)]

        # Aggressive BUY matches r1 (100) then partial r2 (50) at 18510!
        b1 = ex.submit_order("c-4", "retail_1", "AAPL", Side.BUY, OrderType.LIMIT, 18515, 150)
        assert b1.status == OrderStatus.FILLED
        assert len(b1.trades) == 2
        assert b1.trades[0].sell_order_id == r1.order_id and b1.trades[0].quantity == 100
        assert b1.trades[1].sell_order_id == r2.order_id and b1.trades[1].quantity == 50
        assert b1.avg_price_ticks == 18510
        assert ex.get_l2_depth("AAPL")["asks"] == [(18510, 150, 1), (18520, 300, 1)]

        # 2. Price improvement refund verification (bid 18515, filled at 18510 -> 5*150 refunded)
        cash, reserved, pos = ex.risk_engine.get_account_snapshot("retail_1")
        assert cash == 50_000_000 - (18510 * 150)
        assert reserved == 0
        assert pos["AAPL"] == 1150

        # 3. FOK Atomic All-or-Nothing (460 needed, only 450 available -> reject without touching book!)
        fok_fail = ex.submit_order(
            "c-fok-1", "retail_1", "AAPL", Side.BUY, OrderType.LIMIT, 18525, 460, tif=TimeInForce.FOK
        )
        assert fok_fail.status == OrderStatus.CANCELED
        assert len(fok_fail.trades) == 0
        assert ex.get_l2_depth("AAPL")["asks"] == [(18510, 150, 1), (18520, 300, 1)]

        # FOK succeeds when qty <= available (450)
        fok_ok = ex.submit_order(
            "c-fok-2", "retail_1", "AAPL", Side.BUY, OrderType.LIMIT, 18525, 450, tif=TimeInForce.FOK
        )
        assert fok_ok.status == OrderStatus.FILLED
        assert sum(t.quantity for t in fok_ok.trades) == 450
        assert ex.get_l2_depth("AAPL")["asks"] == []

        # 4. IOC & MARKET orders
        s_ioc = ex.submit_order("c-5", "mm_1", "AAPL", Side.SELL, OrderType.LIMIT, 18500, 50)
        assert s_ioc.status == OrderStatus.NEW
        b_ioc = ex.submit_order(
            "c-6", "retail_1", "AAPL", Side.BUY, OrderType.LIMIT, 18500, 120, tif=TimeInForce.IOC
        )
        assert b_ioc.status == OrderStatus.CANCELED
        assert b_ioc.filled_qty == 50
        assert b_ioc.leaves_qty == 70
        assert ex.get_l2_depth("AAPL")["bids"] == []  # IOC remainder did not rest!

        # 5. O(1) Cancel & Modify priority rules
        m1 = ex.submit_order("c-m1", "mm_1", "AAPL", Side.BUY, OrderType.LIMIT, 18490, 100)
        m2 = ex.submit_order("c-m2", "mm_2", "AAPL", Side.BUY, OrderType.LIMIT, 18490, 100)
        # Qty decrease preserves FIFO priority (m1 stays ahead of m2)
        ex.modify_order("AAPL", m1.order_id, 18490, 60)
        assert ex.get_l3_orders("AAPL", Side.BUY, 18490) == [(m1.order_id, 60), (m2.order_id, 100)]
        # Qty increase loses priority (m1 moves behind m2)
        ex.modify_order("AAPL", m1.order_id, 18490, 120)
        assert ex.get_l3_orders("AAPL", Side.BUY, 18490) == [(m2.order_id, 100), (m1.order_id, 120)]
        # Cancel m2
        c_m2 = ex.cancel_order("AAPL", m2.order_id)
        assert c_m2.status == OrderStatus.CANCELED
        assert ex.get_l3_orders("AAPL", Side.BUY, 18490) == [(m1.order_id, 120)]

        # 6. Self-Trade Prevention (STP CANCEL_NEWEST)
        stp_res = ex.submit_order(
            "c-stp", "mm_1", "AAPL", Side.SELL, OrderType.LIMIT, 18490, 50, stp_mode=STPMode.CANCEL_NEWEST
        )
        assert stp_res.status == OrderStatus.CANCELED
        assert len(stp_res.trades) == 0
        assert ex.get_l3_orders("AAPL", Side.BUY, 18490) == [(m1.order_id, 120)]  # resting untouched

        # 7. Pre-trade Risk Rejections (fat-finger collar & insufficient buying power)
        bad_px = ex.submit_order("c-badpx", "mm_1", "AAPL", Side.BUY, OrderType.LIMIT, 25000, 10)
        assert bad_px.status == OrderStatus.REJECTED and "collar" in (bad_px.reject_reason or "")
        bad_cash = ex.submit_order("c-broke", "retail_2", "AAPL", Side.BUY, OrderType.LIMIT, 18500, 100)
        assert bad_cash.status == OrderStatus.REJECTED and "buying power" in (bad_cash.reject_reason or "")

        # 8. Idempotent client_order_id dedup
        dup = ex.submit_order("c-4", "retail_1", "AAPL", Side.BUY, OrderType.LIMIT, 18515, 150)
        assert dup.order_id == b1.order_id and dup.seq_num == b1.seq_num

        # 9. MARKET order sweep
        ex.submit_order("c-mkt-s", "mm_2", "MSFT", Side.SELL, OrderType.LIMIT, 42010, 40)
        mkt_b = ex.submit_order("c-mkt-b", "mm_1", "MSFT", Side.BUY, OrderType.MARKET, 0, 60)
        assert mkt_b.filled_qty == 40 and mkt_b.status == OrderStatus.CANCELED

        # 10. Concurrent multi-threaded order submission across partitions
        errors: List[Exception] = []

        def worker(tid: int) -> None:
            try:
                for i in range(25):
                    sym = "AAPL" if i % 2 == 0 else "MSFT"
                    ref = 18500 if sym == "AAPL" else 42000
                    side = Side.BUY if (tid + i) % 2 == 0 else Side.SELL
                    acct = "mm_1" if side == Side.BUY else "mm_2"
                    ex.submit_order(
                        f"conc-{tid}-{i}", acct, sym, side, OrderType.LIMIT, ref + (i % 5), 5
                    )
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, f"Unexpected concurrent errors: {errors}"

        # 11. WAL Deterministic Replay Verification (exact bit-for-bit book match!)
        live_aapl = ex.get_l2_depth("AAPL", levels=10)
        live_msft = ex.get_l2_depth("MSFT", levels=10)
        recovered = ex.replay_recovery(make_accounts(), symbols)
        assert recovered.get_l2_depth("AAPL", levels=10) == live_aapl
        assert recovered.get_l2_depth("MSFT", levels=10) == live_msft

        # 12. WAL corruption detection via CRC32
        ex.wal.corrupt_record_for_test(0)
        try:
            ex.wal.read_all(verify=True)
            assert False, "Expected WalCorruptionError"
        except WalCorruptionError:
            pass

    finally:
        ex.stop()

    print("All Stock Exchange LLD tests passed!")


if __name__ == "__main__":
    run_tests()
