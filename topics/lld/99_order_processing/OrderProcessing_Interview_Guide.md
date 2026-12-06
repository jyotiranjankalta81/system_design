# 99. Design an Order Processing System — Complete LLD Interview Guide

> **Priority:** P1 | **Key Concepts:** State Pattern (Strict Lifecycle Transitions), Strategy Pattern (Shipping, Tax, Cancellation Refund), Observer / Domain Events, Saga-style Compensation on Failure, Per-Order Thread Safety  
> **Code:** [OrderProcessingSystem.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/99_order_processing/OrderProcessingSystem.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Order Lifecycle States:** What states and valid transitions exist? *(`CREATED -> PAYMENT_PENDING -> PAID -> PACKED -> SHIPPED -> DELIVERED`, plus `CANCELLED` from early states and `REFUNDED` after `PAID`.)*
2. **Pricing & Policies:** Should shipping fees, tax calculation, and cancellation refunds be extensible? *(Yes—`ShippingStrategy`, `TaxStrategy`, `CancellationPolicy`.)*
3. **Payment & Inventory Coordination:** What happens if payment fails after inventory was reserved? *(Compensate by releasing reserved inventory and transitioning order cleanly instead of leaving orphaned holds.)*
4. **Side Effects / Notifications:** How should external systems (email, analytics, warehouse) react to state transitions? *(Via `OrderEventListener` Observer pattern.)*
5. **Concurrency:** What if a user clicks "Cancel" at the exact millisecond a warehouse worker clicks "Ship"? *(Per-order `ReentrantLock` serializes transitions and enforces strict state machine invariants—only one transition wins; the loser gets `InvalidOrderStateException`.)*

---

## 2. State Machine & Class Diagram

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> PAYMENT_PENDING : initiatePayment()
    CREATED --> CANCELLED : cancel()
    PAYMENT_PENDING --> PAID : confirmPayment()
    PAYMENT_PENDING --> CANCELLED : paymentFailed / cancel()
    PAID --> PACKED : pack()
    PAID --> REFUNDED : cancelAndRefund()
    PACKED --> SHIPPED : ship()
    SHIPPED --> DELIVERED : deliver()
    DELIVERED --> REFUNDED : returnAndRefund()
```

```mermaid
classDiagram
    class Order {
        -String orderId
        -OrderStatus status
        -List~OrderItem~ items
        -BigDecimal totalAmount
        -ReentrantLock lock
        +getStatus() OrderStatus
    }

    class OrderStateHandler {
        <<interface>>
        +initiatePayment(Order, OrderContext)
        +confirmPayment(Order, OrderContext)
        +pack(Order, OrderContext)
        +ship(Order, OrderContext)
        +deliver(Order, OrderContext)
        +cancel(Order, OrderContext)
    }

    class TaxStrategy {
        <<interface>>
        +calculateTax(BigDecimal subtotal) BigDecimal
    }

    class ShippingStrategy {
        <<interface>>
        +calculateShipping(Order) BigDecimal
    }

    class CancellationPolicy {
        <<interface>>
        +canCancel(OrderStatus) boolean
        +refundPercentage(OrderStatus) BigDecimal
    }

    class OrderEventListener {
        <<interface>>
        +onOrderEvent(OrderEvent)
    }

    class OrderService {
        -Map~OrderStatus, OrderStateHandler~ stateHandlers
        -InventoryGateway inventory
        -PaymentGateway payment
        -List~OrderEventListener~ listeners
        +createOrder(...) Order
        +checkout(String orderId)
        +shipOrder(String orderId)
        +cancelOrder(String orderId)
    }

    OrderService --> Order
    OrderService --> OrderStateHandler
    OrderService --> TaxStrategy
    OrderService --> ShippingStrategy
    OrderService --> CancellationPolicy
    OrderService --> OrderEventListener
```

---

## 3. SOLID Principles & Design Patterns Applied

1. **State Pattern (`OrderStateHandler`):**
   - Each `OrderStatus` maps to a dedicated handler (`CreatedState`, `PaymentPendingState`, `PaidState`, `PackedState`, `ShippedState`, `DeliveredState`, `CancelledState`, `RefundedState`).
   - Invalid transitions (e.g., `ship()` on `CREATED` or `cancel()` on `SHIPPED`) throw `InvalidOrderStateException` without giant nested `if-else` blocks.
2. **Strategy Pattern (`TaxStrategy`, `ShippingStrategy`, `CancellationPolicy`):**
   - Pricing (Standard vs Express shipping, Flat vs Regional tax) and refund rules (`100%` before pack, `90%` restocking fee after return) are independently swappable.
3. **Observer Pattern (`OrderEventListener`):**
   - Emits immutable `OrderEvent(orderId, fromStatus, toStatus, timestamp, note)` records on every committed transition for audit logs and notifications.
4. **Saga Compensation:**
   - During `checkout()`, if `payment.charge()` returns false or throws, `inventory.release()` is executed automatically before releasing the order lock (or cleanly compensating).

---

## 4. Concurrency & Edge Cases

- **Cancel vs Ship Race:** Both `cancelOrder(id)` and `shipOrder(id)` acquire `order.getLock()`. Whichever runs first updates `order.status` (`CANCELLED` or `SHIPPED`); the second thread sees the new state and fails deterministically with `InvalidOrderStateException`.
- **Idempotency:** Duplicate `createOrder` or `checkout` calls with already-`PAID` state are guarded by state checks.
- **Immutability of Pricing Snapshot:** `subtotal`, `tax`, `shippingFee`, and `totalAmount` are calculated and frozen at order creation so subsequent catalog price edits don't alter an in-flight order.

---

## 5. Complexity & Interview Rapid-Fire Q&A

- **State Transition:** $O(1)$ map lookup + per-order lock.
- **Event Notification:** $O(L)$ where $L$ is registered listeners.

**Q1: Should `OrderEventListener` notifications fire inside or outside `order.lock`?**  
*A:* Ideally **outside** `order.lock` (collect the event inside the lock, publish after `unlock()`) so slow listeners (webhooks/email) never block concurrent state queries or deadlock if a listener calls back into `OrderService`!

**Q2: How would you persist this cleanly in production?**  
*A:* Use the **Transactional Outbox Pattern**: update the `orders` row (`WHERE order_id = ? AND status = ?`) and insert into `order_outbox_events` in one local ACID transaction, then relay asynchronously to Kafka.

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_99 lld/99_order_processing/OrderProcessingSystem.java
java -cp /tmp/lld_99 OrderProcessingSystem
```
