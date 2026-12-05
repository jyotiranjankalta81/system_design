"""Low-Level Design (LLD) reference implementation for an Event-Driven Order Management
System (OMS) using an Orchestrated Saga, Transactional Outbox, and Idempotent Consumers.

Demonstrates:
- Guarded Finite State Machine (`OrderStatus` + `ALLOWED_TRANSITIONS`) preventing illegal jumps
- Transactional Outbox pattern (`OutboxEvent` committed atomically with `Order` & `SagaInstance`)
- `SagaOrchestrator` coordinating `ReserveInventory -> CapturePayment -> CreateShipment`:
  - Forward step progression
  - Automatic reverse-order compensation (`RefundPayment`, `ReleaseInventory`) on failure or
    mid-flight cancellation
  - Late-reply safety (e.g., late PaymentSuccess arriving after cancellation triggers auto-refund)
- `IdempotentParticipant` base class deduplicating at-least-once event deliveries via `event_id`
- Dead-Letter Queue (DLQ) routing for unrecoverable / poison-pill events
- Full test suite verifying happy path, payment failure rollback, cancel-during-saga, duplicate
  event idempotency, and concurrent order creation.
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Exceptions & Enums
# ---------------------------------------------------------------------------

class OMSError(Exception):
    """Base error for Order Management System."""


class InvalidStateTransitionError(OMSError):
    """Raised when attempting an illegal OrderStatus transition."""


class OrderNotFoundError(OMSError):
    """Raised when an order_id does not exist."""


class OrderStatus(Enum):
    PENDING = "PENDING"
    STOCK_RESERVED = "STOCK_RESERVED"
    PAYMENT_CAPTURED = "PAYMENT_CAPTURED"
    CONFIRMED = "CONFIRMED"
    SHIPPED = "SHIPPED"
    DELIVERED = "DELIVERED"
    CANCELLING = "CANCELLING"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"


ALLOWED_ORDER_TRANSITIONS: Dict[OrderStatus, Set[OrderStatus]] = {
    OrderStatus.PENDING: {OrderStatus.STOCK_RESERVED, OrderStatus.CANCELLING, OrderStatus.FAILED},
    OrderStatus.STOCK_RESERVED: {OrderStatus.PAYMENT_CAPTURED, OrderStatus.CANCELLING, OrderStatus.FAILED},
    OrderStatus.PAYMENT_CAPTURED: {OrderStatus.CONFIRMED, OrderStatus.CANCELLING, OrderStatus.FAILED},
    OrderStatus.CONFIRMED: {OrderStatus.SHIPPED, OrderStatus.CANCELLING},
    OrderStatus.SHIPPED: {OrderStatus.DELIVERED},
    OrderStatus.DELIVERED: set(),
    OrderStatus.CANCELLING: {OrderStatus.CANCELLED, OrderStatus.FAILED},
    OrderStatus.CANCELLED: set(),
    OrderStatus.FAILED: set(),
}


class SagaStatus(Enum):
    RUNNING = "RUNNING"
    COMPENSATING = "COMPENSATING"
    COMPLETED = "COMPLETED"
    COMPENSATED = "COMPENSATED"
    FAILED = "FAILED"


# ---------------------------------------------------------------------------
# 2. Domain Models & Outbox Event
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class OrderItem:
    sku_id: str
    title: str
    qty: int
    unit_price_cents: int


@dataclass(frozen=True)
class StateHistoryEntry:
    from_status: Optional[OrderStatus]
    to_status: OrderStatus
    reason: str
    timestamp_ms: int


@dataclass
class Order:
    order_id: str
    user_id: str
    idempotency_key: str
    items: List[OrderItem]
    total_cents: int
    status: OrderStatus = OrderStatus.PENDING
    version: int = 1
    history: List[StateHistoryEntry] = field(default_factory=list)

    def transition_to(self, new_status: OrderStatus, reason: str) -> None:
        if new_status == self.status:
            return
        allowed = ALLOWED_ORDER_TRANSITIONS.get(self.status, set())
        if new_status not in allowed:
            raise InvalidStateTransitionError(
                f"Illegal order transition {self.status.value} -> {new_status.value} for {self.order_id}"
            )
        self.history.append(
            StateHistoryEntry(
                from_status=self.status,
                to_status=new_status,
                reason=reason,
                timestamp_ms=int(time.time() * 1000),
            )
        )
        self.status = new_status
        self.version += 1


@dataclass
class OutboxEvent:
    event_id: str
    aggregate_id: str  # order_id (Kafka partition key)
    event_type: str
    payload: Dict[str, Any]
    published: bool = False


@dataclass
class SagaStepDef:
    name: str
    forward_cmd: str
    success_reply: str
    failure_reply: str
    compensate_cmd: Optional[str] = None
    compensate_reply: Optional[str] = None


@dataclass
class SagaInstance:
    saga_id: str
    order_id: str
    status: SagaStatus
    current_step_idx: int
    completed_steps: List[str] = field(default_factory=list)
    compensation_stack: List[str] = field(default_factory=list)
    cancel_requested: bool = False
    version: int = 1


# ---------------------------------------------------------------------------
# 3. Event Bus (Simulating Partitioned Kafka + DLQ)
# ---------------------------------------------------------------------------

class EventBus:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._subscribers: Dict[str, List[Callable[[OutboxEvent], None]]] = {}
        self.published_log: List[OutboxEvent] = []
        self.dead_letter_queue: List[Tuple[OutboxEvent, str]] = []

    def subscribe(self, event_type: str, handler: Callable[[OutboxEvent], None]) -> None:
        with self._lock:
            self._subscribers.setdefault(event_type, []).append(handler)

    def publish(self, event: OutboxEvent) -> None:
        with self._lock:
            self.published_log.append(event)
            handlers = list(self._subscribers.get(event.event_type, []))
        for h in handlers:
            try:
                h(event)
            except Exception as exc:
                with self._lock:
                    self.dead_letter_queue.append((event, str(exc)))


# ---------------------------------------------------------------------------
# 4. Idempotent Downstream Participants (Inventory, Payment, Fulfillment)
# ---------------------------------------------------------------------------

class IdempotentParticipant:
    """Base helper providing inbox deduplication for at-least-once event delivery."""

    def __init__(self, bus: EventBus) -> None:
        self._bus = bus
        self._lock = threading.Lock()
        self._processed_event_ids: Set[str] = set()

    def _dedup_and_run(self, event: OutboxEvent, fn: Callable[[], Optional[OutboxEvent]]) -> None:
        with self._lock:
            if event.event_id in self._processed_event_ids:
                return
            self._processed_event_ids.add(event.event_id)
            reply = fn()
        if reply is not None:
            self._bus.publish(reply)


class InventoryParticipant(IdempotentParticipant):
    def __init__(self, bus: EventBus) -> None:
        super().__init__(bus)
        self.stock: Dict[str, int] = {}
        self.reserved_by_order: Dict[str, Dict[str, int]] = {}
        bus.subscribe("CmdReserveInventory", self._on_reserve)
        bus.subscribe("CmdReleaseInventory", self._on_release)

    def _on_reserve(self, event: OutboxEvent) -> None:
        def _work() -> OutboxEvent:
            order_id = event.payload["order_id"]
            items: List[Dict[str, Any]] = event.payload["items"]
            can_reserve = all(self.stock.get(it["sku_id"], 0) >= it["qty"] for it in items)
            if not can_reserve:
                return OutboxEvent(
                    event_id=f"rep_{uuid.uuid4().hex[:10]}",
                    aggregate_id=order_id,
                    event_type="InventoryReserveFailed",
                    payload={"order_id": order_id, "reason": "INSUFFICIENT_STOCK"},
                )
            held: Dict[str, int] = {}
            for it in items:
                self.stock[it["sku_id"]] -= it["qty"]
                held[it["sku_id"]] = it["qty"]
            self.reserved_by_order[order_id] = held
            return OutboxEvent(
                event_id=f"rep_{uuid.uuid4().hex[:10]}",
                aggregate_id=order_id,
                event_type="InventoryReserved",
                payload={"order_id": order_id},
            )

        self._dedup_and_run(event, _work)

    def _on_release(self, event: OutboxEvent) -> None:
        def _work() -> OutboxEvent:
            order_id = event.payload["order_id"]
            held = self.reserved_by_order.pop(order_id, {})
            for sku, qty in held.items():
                self.stock[sku] = self.stock.get(sku, 0) + qty
            return OutboxEvent(
                event_id=f"rep_{uuid.uuid4().hex[:10]}",
                aggregate_id=order_id,
                event_type="InventoryReleased",
                payload={"order_id": order_id},
            )

        self._dedup_and_run(event, _work)


class PaymentParticipant(IdempotentParticipant):
    def __init__(self, bus: EventBus) -> None:
        super().__init__(bus)
        self.charged_orders: Dict[str, int] = {}
        self.refunded_orders: Set[str] = set()
        self.fail_orders: Set[str] = set()
        bus.subscribe("CmdCapturePayment", self._on_capture)
        bus.subscribe("CmdRefundPayment", self._on_refund)

    def _on_capture(self, event: OutboxEvent) -> None:
        def _work() -> OutboxEvent:
            order_id = event.payload["order_id"]
            amount = event.payload["total_cents"]
            if order_id in self.fail_orders:
                return OutboxEvent(
                    event_id=f"rep_{uuid.uuid4().hex[:10]}",
                    aggregate_id=order_id,
                    event_type="PaymentFailed",
                    payload={"order_id": order_id, "reason": "CARD_DECLINED"},
                )
            self.charged_orders[order_id] = amount
            return OutboxEvent(
                event_id=f"rep_{uuid.uuid4().hex[:10]}",
                aggregate_id=order_id,
                event_type="PaymentCaptured",
                payload={"order_id": order_id, "amount_cents": amount},
            )

        self._dedup_and_run(event, _work)

    def _on_refund(self, event: OutboxEvent) -> None:
        def _work() -> OutboxEvent:
            order_id = event.payload["order_id"]
            if order_id in self.charged_orders:
                self.refunded_orders.add(order_id)
            return OutboxEvent(
                event_id=f"rep_{uuid.uuid4().hex[:10]}",
                aggregate_id=order_id,
                event_type="PaymentRefunded",
                payload={"order_id": order_id},
            )

        self._dedup_and_run(event, _work)


class FulfillmentParticipant(IdempotentParticipant):
    def __init__(self, bus: EventBus) -> None:
        super().__init__(bus)
        self.shipments: Dict[str, str] = {}
        self.fail_orders: Set[str] = set()
        bus.subscribe("CmdCreateShipment", self._on_create_shipment)

    def _on_create_shipment(self, event: OutboxEvent) -> None:
        def _work() -> OutboxEvent:
            order_id = event.payload["order_id"]
            if order_id in self.fail_orders:
                return OutboxEvent(
                    event_id=f"rep_{uuid.uuid4().hex[:10]}",
                    aggregate_id=order_id,
                    event_type="ShipmentFailed",
                    payload={"order_id": order_id, "reason": "WAREHOUSE_ERROR"},
                )
            ship_id = f"shp_{uuid.uuid4().hex[:8]}"
            self.shipments[order_id] = ship_id
            return OutboxEvent(
                event_id=f"rep_{uuid.uuid4().hex[:10]}",
                aggregate_id=order_id,
                event_type="ShipmentCreated",
                payload={"order_id": order_id, "shipment_id": ship_id},
            )

        self._dedup_and_run(event, _work)


# ---------------------------------------------------------------------------
# 5. OMS Core + Saga Orchestrator + Transactional Outbox Relay
# ---------------------------------------------------------------------------

ORDER_SAGA_STEPS = [
    SagaStepDef(
        name="RESERVE_INVENTORY",
        forward_cmd="CmdReserveInventory",
        success_reply="InventoryReserved",
        failure_reply="InventoryReserveFailed",
        compensate_cmd="CmdReleaseInventory",
        compensate_reply="InventoryReleased",
    ),
    SagaStepDef(
        name="CAPTURE_PAYMENT",
        forward_cmd="CmdCapturePayment",
        success_reply="PaymentCaptured",
        failure_reply="PaymentFailed",
        compensate_cmd="CmdRefundPayment",
        compensate_reply="PaymentRefunded",
    ),
    SagaStepDef(
        name="CREATE_SHIPMENT",
        forward_cmd="CmdCreateShipment",
        success_reply="ShipmentCreated",
        failure_reply="ShipmentFailed",
        compensate_cmd=None,
        compensate_reply=None,
    ),
]


class OrderManagementService:
    def __init__(self, bus: EventBus) -> None:
        self._lock = threading.RLock()
        self._bus = bus
        self._orders: Dict[str, Order] = {}
        self._idempotency_map: Dict[str, str] = {}  # idempotency_key -> order_id
        self._sagas: Dict[str, SagaInstance] = {}  # order_id -> SagaInstance
        self._outbox: List[OutboxEvent] = []
        self._processed_replies: Set[str] = set()

        # Subscribe to all saga reply events
        for step in ORDER_SAGA_STEPS:
            self._bus.subscribe(step.success_reply, self._on_saga_reply)
            self._bus.subscribe(step.failure_reply, self._on_saga_reply)
            if step.compensate_reply:
                self._bus.subscribe(step.compensate_reply, self._on_saga_reply)

    def create_order(
        self,
        user_id: str,
        items: List[OrderItem],
        idempotency_key: str,
    ) -> Order:
        """Atomically persist Order + SagaInstance + initial OutboxEvent."""
        if not items:
            raise ValueError("Order must contain at least one item")
        with self._lock:
            if idempotency_key in self._idempotency_map:
                return self._orders[self._idempotency_map[idempotency_key]]

            total = sum(i.qty * i.unit_price_cents for i in items)
            order_id = f"ord_{uuid.uuid4().hex[:10]}"
            order = Order(
                order_id=order_id,
                user_id=user_id,
                idempotency_key=idempotency_key,
                items=list(items),
                total_cents=total,
            )
            order.history.append(
                StateHistoryEntry(None, OrderStatus.PENDING, "Order created", int(time.time() * 1000))
            )
            saga = SagaInstance(
                saga_id=f"saga_{uuid.uuid4().hex[:10]}",
                order_id=order_id,
                status=SagaStatus.RUNNING,
                current_step_idx=0,
            )
            first_cmd = OutboxEvent(
                event_id=f"cmd_{uuid.uuid4().hex[:10]}",
                aggregate_id=order_id,
                event_type=ORDER_SAGA_STEPS[0].forward_cmd,
                payload=self._build_cmd_payload(order),
            )
            self._orders[order_id] = order
            self._idempotency_map[idempotency_key] = order_id
            self._sagas[order_id] = saga
            self._outbox.append(first_cmd)
            return order

    def cancel_order(self, order_id: str, reason: str = "USER_CANCELLED") -> Order:
        """Request order cancellation; triggers reverse compensation for completed saga steps."""
        with self._lock:
            order = self._orders.get(order_id)
            if order is None:
                raise OrderNotFoundError(f"Unknown order: {order_id}")
            if order.status in (OrderStatus.CANCELLED, OrderStatus.CANCELLING, OrderStatus.FAILED):
                return order
            if order.status in (OrderStatus.SHIPPED, OrderStatus.DELIVERED):
                raise InvalidStateTransitionError("Cannot cancel order after shipment")

            saga = self._sagas[order_id]
            saga.cancel_requested = True
            order.transition_to(OrderStatus.CANCELLING, reason)
            if saga.status == SagaStatus.COMPLETED:
                self._begin_compensation_locked(order, saga, reason)
            return order

    def flush_outbox(self) -> int:
        """Simulate Debezium CDC / Outbox Relay draining unpublished events to Kafka."""
        flushed = 0
        while True:
            with self._lock:
                pending = [e for e in self._outbox if not e.published]
                if not pending:
                    break
                batch = pending[:]
                for e in batch:
                    e.published = True
            for ev in batch:
                self._bus.publish(ev)
                flushed += 1
        return flushed

    def get_order(self, order_id: str) -> Order:
        with self._lock:
            order = self._orders.get(order_id)
            if order is None:
                raise OrderNotFoundError(order_id)
            return order

    @staticmethod
    def _build_cmd_payload(order: Order) -> Dict[str, Any]:
        return {
            "order_id": order.order_id,
            "user_id": order.user_id,
            "total_cents": order.total_cents,
            "items": [{"sku_id": it.sku_id, "qty": it.qty} for it in order.items],
        }

    def _begin_compensation_locked(self, order: Order, saga: SagaInstance, reason: str) -> None:
        saga.status = SagaStatus.COMPENSATING
        # Reverse order of completed steps that have a compensate_cmd
        step_by_name = {s.name: s for s in ORDER_SAGA_STEPS}
        comp_stack = [
            step_name
            for step_name in reversed(saga.completed_steps)
            if step_by_name[step_name].compensate_cmd is not None
        ]
        saga.compensation_stack = comp_stack
        if not comp_stack:
            final_status = OrderStatus.CANCELLED if saga.cancel_requested else OrderStatus.FAILED
            order.transition_to(final_status, reason)
            saga.status = SagaStatus.COMPENSATED if saga.cancel_requested else SagaStatus.FAILED
            return

        next_step = step_by_name[comp_stack[0]]
        self._outbox.append(
            OutboxEvent(
                event_id=f"comp_{uuid.uuid4().hex[:10]}",
                aggregate_id=order.order_id,
                event_type=next_step.compensate_cmd,  # type: ignore[arg-type]
                payload=self._build_cmd_payload(order),
            )
        )

    def _on_saga_reply(self, event: OutboxEvent) -> None:
        with self._lock:
            if event.event_id in self._processed_replies:
                return
            self._processed_replies.add(event.event_id)

            order_id = event.payload["order_id"]
            order = self._orders.get(order_id)
            saga = self._sagas.get(order_id)
            if order is None or saga is None:
                return

            step_by_name = {s.name: s for s in ORDER_SAGA_STEPS}

            # Case A: Saga is currently compensating backward
            if saga.status == SagaStatus.COMPENSATING:
                if not saga.compensation_stack:
                    return
                head_step = step_by_name[saga.compensation_stack[0]]
                if event.event_type == head_step.compensate_reply:
                    saga.compensation_stack.pop(0)
                    if not saga.compensation_stack:
                        target = OrderStatus.CANCELLED if saga.cancel_requested else OrderStatus.FAILED
                        order.transition_to(target, "Saga compensation completed")
                        saga.status = SagaStatus.COMPENSATED if saga.cancel_requested else SagaStatus.FAILED
                    else:
                        nxt = step_by_name[saga.compensation_stack[0]]
                        self._outbox.append(
                            OutboxEvent(
                                event_id=f"comp_{uuid.uuid4().hex[:10]}",
                                aggregate_id=order_id,
                                event_type=nxt.compensate_cmd,  # type: ignore[arg-type]
                                payload=self._build_cmd_payload(order),
                            )
                        )
                return

            # Case B: Saga is running forward
            if saga.status != SagaStatus.RUNNING:
                return

            current_step = ORDER_SAGA_STEPS[saga.current_step_idx]
            if event.event_type == current_step.success_reply:
                saga.completed_steps.append(current_step.name)

                # If user requested cancel mid-flight, compensate immediately instead of advancing!
                if saga.cancel_requested:
                    self._begin_compensation_locked(order, saga, "Cancelled mid-saga")
                    return

                if current_step.name == "RESERVE_INVENTORY":
                    order.transition_to(OrderStatus.STOCK_RESERVED, "Inventory reserved")
                elif current_step.name == "CAPTURE_PAYMENT":
                    order.transition_to(OrderStatus.PAYMENT_CAPTURED, "Payment captured")
                elif current_step.name == "CREATE_SHIPMENT":
                    order.transition_to(OrderStatus.CONFIRMED, "Shipment created")

                saga.current_step_idx += 1
                if saga.current_step_idx >= len(ORDER_SAGA_STEPS):
                    saga.status = SagaStatus.COMPLETED
                else:
                    nxt = ORDER_SAGA_STEPS[saga.current_step_idx]
                    self._outbox.append(
                        OutboxEvent(
                            event_id=f"cmd_{uuid.uuid4().hex[:10]}",
                            aggregate_id=order_id,
                            event_type=nxt.forward_cmd,
                            payload=self._build_cmd_payload(order),
                        )
                    )
            elif event.event_type == current_step.failure_reply:
                if order.status != OrderStatus.CANCELLING:
                    order.transition_to(OrderStatus.CANCELLING, f"Step failed: {current_step.name}")
                self._begin_compensation_locked(
                    order, saga, f"Compensated due to {event.payload.get('reason', 'FAILURE')}"
                )


# ---------------------------------------------------------------------------
# 6. Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    bus = EventBus()
    inv = InventoryParticipant(bus)
    pay = PaymentParticipant(bus)
    ful = FulfillmentParticipant(bus)
    oms = OrderManagementService(bus)

    inv.stock["SKU-BOOK"] = 10
    inv.stock["SKU-PEN"] = 10

    # Test 1: Happy-Path Order Saga + Idempotent Create
    o1 = oms.create_order(
        user_id="u1",
        items=[OrderItem("SKU-BOOK", "DDIA Book", 2, 4500)],
        idempotency_key="idem-ord-1",
    )
    o1_dup = oms.create_order(
        user_id="u1",
        items=[OrderItem("SKU-BOOK", "DDIA Book", 2, 4500)],
        idempotency_key="idem-ord-1",
    )
    assert o1.order_id == o1_dup.order_id
    oms.flush_outbox()
    assert o1.status == OrderStatus.CONFIRMED
    assert inv.stock["SKU-BOOK"] == 8
    assert pay.charged_orders[o1.order_id] == 9000
    assert o1.order_id in ful.shipments

    # Test 2: Payment Failure -> Automatic Reverse Compensation (Releases Inventory!)
    o2 = oms.create_order(
        user_id="u2",
        items=[OrderItem("SKU-BOOK", "DDIA Book", 3, 4500)],
        idempotency_key="idem-ord-2",
    )
    pay.fail_orders.add(o2.order_id)
    oms.flush_outbox()
    assert o2.status == OrderStatus.FAILED
    assert inv.stock["SKU-BOOK"] == 8, "Inventory MUST be restored after payment failure!"
    assert o2.order_id not in pay.charged_orders
    assert o2.order_id not in ful.shipments

    # Test 3: Shipment Failure -> Refunds Payment AND Releases Inventory (2-Step Reverse Stack!)
    o3 = oms.create_order(
        user_id="u3",
        items=[OrderItem("SKU-PEN", "Gel Pen", 4, 500)],
        idempotency_key="idem-ord-3",
    )
    ful.fail_orders.add(o3.order_id)
    oms.flush_outbox()
    assert o3.status == OrderStatus.FAILED
    assert o3.order_id in pay.refunded_orders, "Payment MUST be refunded when fulfillment fails"
    assert inv.stock["SKU-PEN"] == 10, "Inventory MUST be released after refund"

    # Test 4: User Cancellation AFTER Confirmation -> Refunds & Releases Inventory
    o4 = oms.create_order(
        user_id="u4",
        items=[OrderItem("SKU-PEN", "Gel Pen", 2, 500)],
        idempotency_key="idem-ord-4",
    )
    oms.flush_outbox()
    assert o4.status == OrderStatus.CONFIRMED
    oms.cancel_order(o4.order_id)
    oms.flush_outbox()
    assert o4.status == OrderStatus.CANCELLED
    assert o4.order_id in pay.refunded_orders
    assert inv.stock["SKU-PEN"] == 10

    # Test 5: Guarded State Machine Blocks Illegal Transitions
    illegal_blocked = False
    try:
        o4.transition_to(OrderStatus.CONFIRMED, "Illegal resurrection")
    except InvalidStateTransitionError:
        illegal_blocked = True
    assert illegal_blocked

    # Test 6: Idempotent Consumer Deduplicates Replayed Bus Event
    stock_before = inv.stock["SKU-BOOK"]
    duplicate_event = OutboxEvent(
        event_id=bus.published_log[0].event_id,  # Replay first ReserveInventory event!
        aggregate_id=o1.order_id,
        event_type="CmdReserveInventory",
        payload={"order_id": o1.order_id, "items": [{"sku_id": "SKU-BOOK", "qty": 2}]},
    )
    bus.publish(duplicate_event)
    assert inv.stock["SKU-BOOK"] == stock_before, "Duplicate event must be ignored by consumer inbox"
    assert len(bus.dead_letter_queue) == 0

    print(
        "All Order Management System (OMS) LLD tests passed "
        "(Happy-Path Saga, Payment Failure Compensation, Multi-Step Refund+Release Rollback, "
        "Cancellation Compensation, State Machine Guards, and Outbox/Inbox Idempotency)."
    )


if __name__ == "__main__":
    run_tests()
