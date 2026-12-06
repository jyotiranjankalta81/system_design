import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Order Processing System (LLD 99):
 * - State Pattern: Explicit OrderStateHandler per OrderStatus enforcing valid transitions
 * - Strategy Pattern: TaxStrategy, ShippingStrategy, CancellationPolicy
 * - Observer Pattern: OrderEventListener receives immutable OrderEvent logs outside order lock
 * - Saga Compensation: Releases reserved inventory automatically if payment authorization/capture fails
 * - Concurrency: Per-order ReentrantLock prevents race conditions (e.g. concurrent cancel vs ship)
 */
public class OrderProcessingSystem {

    // ========================== Enums & Exceptions ==========================

    public enum OrderStatus {
        CREATED,
        PAYMENT_PENDING,
        PAID,
        PACKED,
        SHIPPED,
        DELIVERED,
        CANCELLED,
        REFUNDED
    }

    public static class OrderException extends RuntimeException {
        public OrderException(String message) { super(message); }
    }

    public static class InvalidOrderStateException extends OrderException {
        public InvalidOrderStateException(String message) { super(message); }
    }

    // ========================== Domain Models ==========================

    public static final class OrderItem {
        private final String sku;
        private final int quantity;
        private final BigDecimal unitPrice;

        public OrderItem(String sku, int quantity, BigDecimal unitPrice) {
            if (quantity <= 0) throw new IllegalArgumentException("quantity must be > 0");
            this.sku = Objects.requireNonNull(sku, "sku");
            this.quantity = quantity;
            this.unitPrice = Objects.requireNonNull(unitPrice, "unitPrice");
        }

        public String getSku() { return sku; }
        public int getQuantity() { return quantity; }
        public BigDecimal getUnitPrice() { return unitPrice; }
        public BigDecimal lineTotal() { return unitPrice.multiply(BigDecimal.valueOf(quantity)); }
    }

    public static final class OrderEvent {
        private final String orderId;
        private final OrderStatus fromStatus;
        private final OrderStatus toStatus;
        private final Instant timestamp;
        private final String note;

        public OrderEvent(String orderId, OrderStatus fromStatus, OrderStatus toStatus, String note) {
            this.orderId = orderId;
            this.fromStatus = fromStatus;
            this.toStatus = toStatus;
            this.timestamp = Instant.now();
            this.note = note;
        }

        public String getOrderId() { return orderId; }
        public OrderStatus getFromStatus() { return fromStatus; }
        public OrderStatus getToStatus() { return toStatus; }
        public Instant getTimestamp() { return timestamp; }
        public String getNote() { return note; }
    }

    public static final class Order {
        private final String orderId;
        private final String customerId;
        private final List<OrderItem> items;
        private final BigDecimal subtotal;
        private final BigDecimal taxAmount;
        private final BigDecimal shippingFee;
        private final BigDecimal totalAmount;
        private final ReentrantLock lock = new ReentrantLock();

        private OrderStatus status = OrderStatus.CREATED;
        private BigDecimal refundedAmount = BigDecimal.ZERO;
        private boolean inventoryReserved = false;

        public Order(
                String orderId,
                String customerId,
                List<OrderItem> items,
                BigDecimal subtotal,
                BigDecimal taxAmount,
                BigDecimal shippingFee) {
            this.orderId = orderId;
            this.customerId = customerId;
            this.items = Collections.unmodifiableList(new ArrayList<>(items));
            this.subtotal = subtotal;
            this.taxAmount = taxAmount;
            this.shippingFee = shippingFee;
            this.totalAmount = subtotal.add(taxAmount).add(shippingFee);
        }

        public String getOrderId() { return orderId; }
        public String getCustomerId() { return customerId; }
        public List<OrderItem> getItems() { return items; }
        public BigDecimal getSubtotal() { return subtotal; }
        public BigDecimal getTaxAmount() { return taxAmount; }
        public BigDecimal getShippingFee() { return shippingFee; }
        public BigDecimal getTotalAmount() { return totalAmount; }
        public BigDecimal getRefundedAmount() { return refundedAmount; }
        public OrderStatus getStatus() {
            lock.lock();
            try { return status; } finally { lock.unlock(); }
        }

        ReentrantLock getLock() { return lock; }
        OrderStatus getStatusLocked() { return status; }
        void setStatusLocked(OrderStatus status) { this.status = status; }
        boolean isInventoryReserved() { return inventoryReserved; }
        void setInventoryReserved(boolean reserved) { this.inventoryReserved = reserved; }
        void setRefundedAmount(BigDecimal refundedAmount) { this.refundedAmount = refundedAmount; }
    }

    // ========================== Strategies & Gateways ==========================

    public interface TaxStrategy {
        BigDecimal calculateTax(BigDecimal subtotal);
    }

    public static final class FlatRateTaxStrategy implements TaxStrategy {
        private final BigDecimal rate;

        public FlatRateTaxStrategy(BigDecimal rate) {
            this.rate = rate;
        }

        @Override
        public BigDecimal calculateTax(BigDecimal subtotal) {
            return subtotal.multiply(rate).setScale(2, RoundingMode.HALF_UP);
        }
    }

    public interface ShippingStrategy {
        BigDecimal calculateShipping(BigDecimal subtotal, List<OrderItem> items);
    }

    public static final class StandardShippingStrategy implements ShippingStrategy {
        private final BigDecimal freeThreshold;
        private final BigDecimal flatFee;

        public StandardShippingStrategy(BigDecimal freeThreshold, BigDecimal flatFee) {
            this.freeThreshold = freeThreshold;
            this.flatFee = flatFee;
        }

        @Override
        public BigDecimal calculateShipping(BigDecimal subtotal, List<OrderItem> items) {
            return subtotal.compareTo(freeThreshold) >= 0 ? BigDecimal.ZERO : flatFee;
        }
    }

    public static final class ExpressShippingStrategy implements ShippingStrategy {
        private final BigDecimal perItemFee;

        public ExpressShippingStrategy(BigDecimal perItemFee) {
            this.perItemFee = perItemFee;
        }

        @Override
        public BigDecimal calculateShipping(BigDecimal subtotal, List<OrderItem> items) {
            int qty = items.stream().mapToInt(OrderItem::getQuantity).sum();
            return perItemFee.multiply(BigDecimal.valueOf(qty)).setScale(2, RoundingMode.HALF_UP);
        }
    }

    public interface CancellationPolicy {
        boolean canCancel(OrderStatus status);
        BigDecimal refundRatio(OrderStatus status);
    }

    public static final class DefaultCancellationPolicy implements CancellationPolicy {
        @Override
        public boolean canCancel(OrderStatus status) {
            return status == OrderStatus.CREATED
                    || status == OrderStatus.PAYMENT_PENDING
                    || status == OrderStatus.PAID
                    || status == OrderStatus.PACKED;
        }

        @Override
        public BigDecimal refundRatio(OrderStatus status) {
            if (status == OrderStatus.PAID) return BigDecimal.ONE;
            if (status == OrderStatus.PACKED) return new BigDecimal("0.90"); // 10% packing fee
            return BigDecimal.ZERO;
        }
    }

    public interface InventoryGateway {
        boolean reserve(String orderId, List<OrderItem> items);
        void release(String orderId, List<OrderItem> items);
    }

    public interface PaymentGateway {
        boolean charge(String orderId, String customerId, BigDecimal amount);
        void refund(String orderId, BigDecimal amount);
    }

    public interface OrderEventListener {
        void onOrderEvent(OrderEvent event);
    }

    // ========================== State Pattern ==========================

    private interface OrderStateHandler {
        OrderEvent checkout(Order order, OrderService ctx);
        OrderEvent pack(Order order, OrderService ctx);
        OrderEvent ship(Order order, OrderService ctx);
        OrderEvent deliver(Order order, OrderService ctx);
        OrderEvent cancel(Order order, OrderService ctx, String reason);
    }

    private static abstract class BaseStateHandler implements OrderStateHandler {
        @Override
        public OrderEvent checkout(Order order, OrderService ctx) {
            throw new InvalidOrderStateException("Cannot checkout from state " + order.getStatusLocked());
        }

        @Override
        public OrderEvent pack(Order order, OrderService ctx) {
            throw new InvalidOrderStateException("Cannot pack from state " + order.getStatusLocked());
        }

        @Override
        public OrderEvent ship(Order order, OrderService ctx) {
            throw new InvalidOrderStateException("Cannot ship from state " + order.getStatusLocked());
        }

        @Override
        public OrderEvent deliver(Order order, OrderService ctx) {
            throw new InvalidOrderStateException("Cannot deliver from state " + order.getStatusLocked());
        }

        @Override
        public OrderEvent cancel(Order order, OrderService ctx, String reason) {
            throw new InvalidOrderStateException("Cannot cancel from state " + order.getStatusLocked());
        }
    }

    // ========================== Order Service ==========================

    public static final class OrderService {
        private final Map<String, Order> orders = new ConcurrentHashMap<>();
        private final Map<OrderStatus, OrderStateHandler> handlers = new EnumMap<>(OrderStatus.class);
        private final List<OrderEventListener> listeners = new CopyOnWriteArrayList<>();
        private final InventoryGateway inventoryGateway;
        private final PaymentGateway paymentGateway;
        private final TaxStrategy taxStrategy;
        private final ShippingStrategy shippingStrategy;
        private final CancellationPolicy cancellationPolicy;

        public OrderService(
                InventoryGateway inventoryGateway,
                PaymentGateway paymentGateway,
                TaxStrategy taxStrategy,
                ShippingStrategy shippingStrategy,
                CancellationPolicy cancellationPolicy) {
            this.inventoryGateway = Objects.requireNonNull(inventoryGateway);
            this.paymentGateway = Objects.requireNonNull(paymentGateway);
            this.taxStrategy = Objects.requireNonNull(taxStrategy);
            this.shippingStrategy = Objects.requireNonNull(shippingStrategy);
            this.cancellationPolicy = Objects.requireNonNull(cancellationPolicy);
            initStateHandlers();
        }

        private void initStateHandlers() {
            handlers.put(OrderStatus.CREATED, new BaseStateHandler() {
                @Override
                public OrderEvent checkout(Order order, OrderService ctx) {
                    if (!ctx.inventoryGateway.reserve(order.getOrderId(), order.getItems())) {
                        throw new OrderException("Insufficient inventory for order " + order.getOrderId());
                    }
                    order.setInventoryReserved(true);
                    order.setStatusLocked(OrderStatus.PAYMENT_PENDING);

                    boolean paid;
                    try {
                        paid = ctx.paymentGateway.charge(
                                order.getOrderId(), order.getCustomerId(), order.getTotalAmount());
                    } catch (RuntimeException ex) {
                        compensateFailedPayment(order, ctx);
                        throw ex;
                    }

                    if (!paid) {
                        compensateFailedPayment(order, ctx);
                        return new OrderEvent(order.getOrderId(), OrderStatus.CREATED, OrderStatus.CANCELLED,
                                "Payment declined; inventory released");
                    }
                    order.setStatusLocked(OrderStatus.PAID);
                    return new OrderEvent(order.getOrderId(), OrderStatus.CREATED, OrderStatus.PAID,
                            "Inventory reserved & payment captured");
                }

                @Override
                public OrderEvent cancel(Order order, OrderService ctx, String reason) {
                    order.setStatusLocked(OrderStatus.CANCELLED);
                    return new OrderEvent(order.getOrderId(), OrderStatus.CREATED, OrderStatus.CANCELLED, reason);
                }
            });

            handlers.put(OrderStatus.PAID, new BaseStateHandler() {
                @Override
                public OrderEvent pack(Order order, OrderService ctx) {
                    order.setStatusLocked(OrderStatus.PACKED);
                    return new OrderEvent(order.getOrderId(), OrderStatus.PAID, OrderStatus.PACKED, "Order packed");
                }

                @Override
                public OrderEvent cancel(Order order, OrderService ctx, String reason) {
                    return processRefundCancel(order, ctx, OrderStatus.PAID, reason);
                }
            });

            handlers.put(OrderStatus.PACKED, new BaseStateHandler() {
                @Override
                public OrderEvent ship(Order order, OrderService ctx) {
                    order.setStatusLocked(OrderStatus.SHIPPED);
                    return new OrderEvent(order.getOrderId(), OrderStatus.PACKED, OrderStatus.SHIPPED, "Dispatched");
                }

                @Override
                public OrderEvent cancel(Order order, OrderService ctx, String reason) {
                    return processRefundCancel(order, ctx, OrderStatus.PACKED, reason);
                }
            });

            handlers.put(OrderStatus.SHIPPED, new BaseStateHandler() {
                @Override
                public OrderEvent deliver(Order order, OrderService ctx) {
                    order.setStatusLocked(OrderStatus.DELIVERED);
                    return new OrderEvent(order.getOrderId(), OrderStatus.SHIPPED, OrderStatus.DELIVERED, "Delivered");
                }
            });

            handlers.put(OrderStatus.DELIVERED, new BaseStateHandler() {});
            handlers.put(OrderStatus.CANCELLED, new BaseStateHandler() {});
            handlers.put(OrderStatus.REFUNDED, new BaseStateHandler() {});
            handlers.put(OrderStatus.PAYMENT_PENDING, new BaseStateHandler() {});
        }

        private void compensateFailedPayment(Order order, OrderService ctx) {
            if (order.isInventoryReserved()) {
                ctx.inventoryGateway.release(order.getOrderId(), order.getItems());
                order.setInventoryReserved(false);
            }
            order.setStatusLocked(OrderStatus.CANCELLED);
        }

        private OrderEvent processRefundCancel(
                Order order, OrderService ctx, OrderStatus from, String reason) {
            if (!ctx.cancellationPolicy.canCancel(from)) {
                throw new InvalidOrderStateException("Cancellation disallowed in state " + from);
            }
            BigDecimal ratio = ctx.cancellationPolicy.refundRatio(from);
            BigDecimal refundAmt = order.getTotalAmount().multiply(ratio).setScale(2, RoundingMode.HALF_UP);
            if (refundAmt.compareTo(BigDecimal.ZERO) > 0) {
                ctx.paymentGateway.refund(order.getOrderId(), refundAmt);
                order.setRefundedAmount(refundAmt);
            }
            if (order.isInventoryReserved()) {
                ctx.inventoryGateway.release(order.getOrderId(), order.getItems());
                order.setInventoryReserved(false);
            }
            order.setStatusLocked(OrderStatus.REFUNDED);
            return new OrderEvent(order.getOrderId(), from, OrderStatus.REFUNDED, reason);
        }

        public void addListener(OrderEventListener listener) {
            listeners.add(Objects.requireNonNull(listener));
        }

        public Order createOrder(String customerId, List<OrderItem> items) {
            if (items == null || items.isEmpty()) {
                throw new IllegalArgumentException("Order must contain at least one item");
            }
            BigDecimal subtotal = items.stream()
                    .map(OrderItem::lineTotal)
                    .reduce(BigDecimal.ZERO, BigDecimal::add)
                    .setScale(2, RoundingMode.HALF_UP);
            BigDecimal tax = taxStrategy.calculateTax(subtotal);
            BigDecimal shipping = shippingStrategy.calculateShipping(subtotal, items);
            String id = "ORD-" + UUID.randomUUID().toString().substring(0, 8);
            Order order = new Order(id, customerId, items, subtotal, tax, shipping);
            orders.put(id, order);
            notifyListeners(new OrderEvent(id, null, OrderStatus.CREATED, "Order created"));
            return order;
        }

        public OrderStatus checkout(String orderId) {
            return transition(orderId, (h, o) -> h.checkout(o, this));
        }

        public OrderStatus pack(String orderId) {
            return transition(orderId, (h, o) -> h.pack(o, this));
        }

        public OrderStatus ship(String orderId) {
            return transition(orderId, (h, o) -> h.ship(o, this));
        }

        public OrderStatus deliver(String orderId) {
            return transition(orderId, (h, o) -> h.deliver(o, this));
        }

        public OrderStatus cancel(String orderId, String reason) {
            return transition(orderId, (h, o) -> h.cancel(o, this, reason));
        }

        public Order getOrder(String orderId) {
            Order o = orders.get(orderId);
            if (o == null) throw new OrderException("Unknown order: " + orderId);
            return o;
        }

        @FunctionalInterface
        private interface TransitionAction {
            OrderEvent apply(OrderStateHandler handler, Order order);
        }

        private OrderStatus transition(String orderId, TransitionAction action) {
            Order order = getOrder(orderId);
            OrderEvent event;
            OrderStatus resultStatus;
            order.getLock().lock();
            try {
                OrderStateHandler handler = handlers.get(order.getStatusLocked());
                event = action.apply(handler, order);
                resultStatus = order.getStatusLocked();
            } finally {
                order.getLock().unlock();
            }
            // Publish event outside the lock to prevent listener re-entrancy deadlocks
            notifyListeners(event);
            return resultStatus;
        }

        private void notifyListeners(OrderEvent event) {
            for (OrderEventListener listener : listeners) {
                listener.onOrderEvent(event);
            }
        }
    }

    // ========================== Mock Gateways for Testing ==========================

    private static final class InMemoryInventoryGateway implements InventoryGateway {
        final Map<String, Integer> stock = new ConcurrentHashMap<>();
        final AtomicInteger releaseCalls = new AtomicInteger(0);

        InMemoryInventoryGateway(Map<String, Integer> initial) {
            stock.putAll(initial);
        }

        @Override
        public synchronized boolean reserve(String orderId, List<OrderItem> items) {
            for (OrderItem item : items) {
                if (stock.getOrDefault(item.getSku(), 0) < item.getQuantity()) {
                    return false;
                }
            }
            for (OrderItem item : items) {
                stock.put(item.getSku(), stock.get(item.getSku()) - item.getQuantity());
            }
            return true;
        }

        @Override
        public synchronized void release(String orderId, List<OrderItem> items) {
            releaseCalls.incrementAndGet();
            for (OrderItem item : items) {
                stock.put(item.getSku(), stock.getOrDefault(item.getSku(), 0) + item.getQuantity());
            }
        }
    }

    private static final class TogglePaymentGateway implements PaymentGateway {
        volatile boolean shouldFail = false;
        final List<BigDecimal> refundedAmounts = Collections.synchronizedList(new ArrayList<>());

        @Override
        public boolean charge(String orderId, String customerId, BigDecimal amount) {
            return !shouldFail;
        }

        @Override
        public void refund(String orderId, BigDecimal amount) {
            refundedAmounts.add(amount);
        }
    }

    // ========================== Self-Test Suite ==========================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        InMemoryInventoryGateway inv = new InMemoryInventoryGateway(Map.of("SKU-1", 100, "SKU-2", 5));
        TogglePaymentGateway pay = new TogglePaymentGateway();
        List<OrderEvent> events = Collections.synchronizedList(new ArrayList<>());

        OrderService svc = new OrderService(
                inv,
                pay,
                new FlatRateTaxStrategy(new BigDecimal("0.10")),
                new StandardShippingStrategy(new BigDecimal("100.00"), new BigDecimal("15.00")),
                new DefaultCancellationPolicy());
        svc.addListener(events::add);

        // 1. Happy path + Strategy pricing check
        Order o1 = svc.createOrder("cust-1", List.of(new OrderItem("SKU-1", 2, new BigDecimal("30.00"))));
        // subtotal = 60, tax = 6, shipping = 15 (< 100) => total = 81.00
        check(o1.getTotalAmount().compareTo(new BigDecimal("81.00")) == 0, "Total should be 81.00");
        check(svc.checkout(o1.getOrderId()) == OrderStatus.PAID, "Checkout -> PAID");
        check(inv.stock.get("SKU-1") == 98, "Stock should decrement to 98");
        check(svc.pack(o1.getOrderId()) == OrderStatus.PACKED, "Pack -> PACKED");
        check(svc.ship(o1.getOrderId()) == OrderStatus.SHIPPED, "Ship -> SHIPPED");
        check(svc.deliver(o1.getOrderId()) == OrderStatus.DELIVERED, "Deliver -> DELIVERED");

        // 2. Invalid state transition guard
        boolean invalidCancel = false;
        try {
            svc.cancel(o1.getOrderId(), "changed mind");
        } catch (InvalidOrderStateException e) {
            invalidCancel = true;
        }
        check(invalidCancel, "Cannot cancel DELIVERED order");

        // 3. Payment failure saga compensation (inventory released)
        pay.shouldFail = true;
        Order o2 = svc.createOrder("cust-2", List.of(new OrderItem("SKU-2", 3, new BigDecimal("20.00"))));
        OrderStatus failedStatus = svc.checkout(o2.getOrderId());
        check(failedStatus == OrderStatus.CANCELLED, "Declined payment -> CANCELLED");
        check(inv.stock.get("SKU-2") == 5, "Inventory must be compensated back to 5");
        pay.shouldFail = false;

        // 4. Cancel after PACKED triggers 90% refund & inventory release
        Order o3 = svc.createOrder("cust-3", List.of(new OrderItem("SKU-2", 2, new BigDecimal("50.00"))));
        // subtotal=100, tax=10, shipping=0 => total=110.00
        svc.checkout(o3.getOrderId());
        svc.pack(o3.getOrderId());
        check(svc.cancel(o3.getOrderId(), "customer cancel") == OrderStatus.REFUNDED, "Cancel PACKED -> REFUNDED");
        check(o3.getRefundedAmount().compareTo(new BigDecimal("99.00")) == 0, "90% refund of 110.00 = 99.00");
        check(inv.stock.get("SKU-2") == 5, "Cancelled packed order must release inventory");

        // 5. Concurrent ship vs cancel race test (exactly one wins, zero inconsistent states)
        int races = 20;
        AtomicInteger shipWins = new AtomicInteger(0);
        AtomicInteger cancelWins = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        for (int i = 0; i < races; i++) {
            Order raceOrder = svc.createOrder("racer", List.of(new OrderItem("SKU-1", 1, new BigDecimal("10.00"))));
            svc.checkout(raceOrder.getOrderId());
            svc.pack(raceOrder.getOrderId());
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(2);
            pool.submit(() -> {
                try {
                    start.await();
                    svc.ship(raceOrder.getOrderId());
                    shipWins.incrementAndGet();
                } catch (InvalidOrderStateException | InterruptedException ignored) {
                } finally {
                    done.countDown();
                }
            });
            pool.submit(() -> {
                try {
                    start.await();
                    svc.cancel(raceOrder.getOrderId(), "late cancel");
                    cancelWins.incrementAndGet();
                } catch (InvalidOrderStateException | InterruptedException ignored) {
                } finally {
                    done.countDown();
                }
            });
            start.countDown();
            check(done.await(2, TimeUnit.SECONDS), "Race should complete");
            OrderStatus finalSt = raceOrder.getStatus();
            check(finalSt == OrderStatus.SHIPPED || finalSt == OrderStatus.REFUNDED,
                    "Final status must be strictly SHIPPED or REFUNDED");
        }
        pool.shutdown();
        check(shipWins.get() + cancelWins.get() == races,
                "Exactly one of ship/cancel must win each race");
        check(!events.isEmpty(), "Observer listeners should receive order events");

        System.out.println("ALL OrderProcessingSystem TESTS PASSED! (shipWins="
                + shipWins.get() + ", cancelWins=" + cancelWins.get() + ")");
    }
}
