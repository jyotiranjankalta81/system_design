# Payment Processing Framework — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **Multiple Payment Methods**: Support `CARD`, `UPI`, `WALLET`, and `NET_BANKING`, each with instrument-specific metadata validation.
2. **Multi-Gateway Adapter Abstraction**: Integrate multiple payment providers (`StripeGateway`, `RazorpayGateway`) behind a unified `PaymentGateway` interface (`authorize`, `capture`, `refund`).
3. **Configurable Routing**: Route payments dynamically via `GatewayRouterStrategy` (e.g., lowest processing fee or primary + backup failover).
4. **Transaction State Machine**: Enforce strict lifecycle states: `CREATED -> AUTHORIZED -> CAPTURED -> REFUNDED` (and `FAILED` from `CREATED`/`AUTHORIZED`).
5. **Retry & Failover**: Retry transient network errors (`TransientGatewayException`) up to `maxRetriesPerGateway`, then fail over to the next eligible gateway; stop immediately on permanent declines (`PermanentDeclineException`) for that gateway.
6. **Idempotency Deduplication**: Guarantee at-most-once gateway execution per `idempotencyKey` and reject key reuse with mismatched payloads (`IdempotencyConflictException`).

### Non-Functional Requirements (NFR) & Core Invariants
- **At-Most-Once Charging**: Concurrent retries with the same `idempotencyKey` must never result in multiple `authorize`/`capture` charges.
- **Valid State Transitions Only**: Terminal states (`FAILED`, `REFUNDED`) cannot transition further; `CREATED` cannot jump directly to `CAPTURED` or `REFUNDED`.
- **Non-Blocking Key Isolation**: Concurrent payments with *different* `idempotencyKey`s must proceed in parallel without global serialization.

---

## 2. Core Entities & Diagrams

### Class Diagram
```mermaid
classDiagram
    class PaymentRequest {
        -String idempotencyKey
        -String orderId
        -BigDecimal amount
        -PaymentMethod method
        +fingerprint() String
    }
    class PaymentTransaction {
        -String transactionId
        -PaymentStatus status
        -String gatewayName
        -String gatewayReference
        +transitionTo(PaymentStatus) void
    }
    class PaymentValidatorFactory {
        +getValidator(PaymentMethod) PaymentValidator
    }
    class PaymentGateway {
        <<interface>>
        +supports(PaymentMethod) boolean
        +estimateFee(PaymentRequest) BigDecimal
        +authorize(PaymentRequest) String
        +capture(String, BigDecimal) String
        +refund(String, BigDecimal) void
    }
    class AbstractPaymentGateway {
        <<abstract>>
        +authorize(PaymentRequest) String
        #doAuthorize(PaymentRequest)* String
        #doCapture(String, BigDecimal)* String
        #doRefund(String, BigDecimal)* void
    }
    class StripeGateway
    class RazorpayGateway
    class GatewayRouterStrategy {
        <<interface>>
        +route(PaymentRequest, List~PaymentGateway~) List~PaymentGateway~
    }
    class LowestFeeRouterStrategy
    class PrimaryFailoverRouterStrategy
    class IdempotencyStore {
        -ConcurrentHashMap~String, Entry~ entries
        +executeIdempotently(PaymentRequest, Supplier) PaymentTransaction
    }
    class PaymentProcessor {
        -List~PaymentGateway~ gateways
        -GatewayRouterStrategy routerStrategy
        -IdempotencyStore idempotencyStore
        +processPayment(PaymentRequest) PaymentTransaction
        +refund(String) PaymentTransaction
    }

    PaymentGateway <|.. AbstractPaymentGateway
    AbstractPaymentGateway <|-- StripeGateway
    AbstractPaymentGateway <|-- RazorpayGateway
    GatewayRouterStrategy <|.. LowestFeeRouterStrategy
    GatewayRouterStrategy <|.. PrimaryFailoverRouterStrategy
    PaymentProcessor --> IdempotencyStore
    PaymentProcessor --> GatewayRouterStrategy
    PaymentProcessor "1" *-- "*" PaymentGateway
    PaymentProcessor ..> PaymentValidatorFactory
    PaymentProcessor ..> PaymentTransaction
```

### PaymentTransaction State Diagram
```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> AUTHORIZED : "gateway.authorize() succeeds"
    CREATED --> FAILED : "no gateway / all gateways fail"
    AUTHORIZED --> CAPTURED : "gateway.capture() succeeds"
    AUTHORIZED --> FAILED : "capture fails"
    CAPTURED --> REFUNDED : "refund()"
    FAILED --> [*]
    REFUNDED --> [*]
```

---

## 3. SOLID Principles & Design Patterns Applied

| Pattern / Principle | Concrete Mapping | Why It Matters |
|---|---|---|
| **Factory Pattern** | `PaymentValidatorFactory.getValidator(PaymentMethod)` | Isolates per-instrument validation (`cardLast4`, `upiVpa`, `walletId`, `bankCode`) from orchestration logic. |
| **Adapter + Template Method (OCP)** | `PaymentGateway` interface + `AbstractPaymentGateway` (`authorize` final template calling `doAuthorize`) | Normalizes heterogeneous external SDKs and enforces capability checks before delegating to provider hooks. |
| **Strategy Pattern (OCP / DIP)** | `GatewayRouterStrategy` (`LowestFeeRouterStrategy`, `PrimaryFailoverRouterStrategy`) | Routing policy can switch at runtime (e.g., cost optimization vs. high-availability failover) with zero core changes. |
| **State Machine Guard** | `PaymentTransaction.ALLOWED_TRANSITIONS` + `transitionTo()` | Prevents illegal transitions (double refund, capturing an un-authorized payment) under concurrency. |

---

## 4. Thread Safety, Concurrency & Idempotency Design

1. **In-Flight Deduplication via `CompletableFuture` (`IdempotencyStore`)**:
   - Uses `ConcurrentHashMap.putIfAbsent(idempotencyKey, new Entry(fingerprint, newFuture))`.
   - The *single* winning thread executes the payment pipeline and completes `newFuture`.
   - Any concurrent duplicate thread finds `existing != null`, verifies `existing.fingerprint().equals(fp)` (throwing `IdempotencyConflictException` on payload tampering), and awaits `existing.future().get()`.
   - Because each unique `idempotencyKey` has its own `CompletableFuture`, unrelated keys never block each other, and duplicate threads don't busy-wait or trigger duplicate gateway calls.
2. **Thread-Safe Transaction State Guard**:
   - `PaymentTransaction` guards `status` and gateway metadata with a per-transaction `ReentrantLock`, ensuring atomic `ALLOWED_TRANSITIONS` checks (e.g., two concurrent `refund(txId)` calls cannot both succeed).

---

## 5. Extensibility & Trade-offs

- **In-Memory `IdempotencyStore` vs Distributed Store**: Single-JVM `ConcurrentHashMap` + `CompletableFuture` works within one node. Across multiple API servers, back this with a database `UNIQUE(idempotency_key)` constraint (or Redis `SET NX` lease + DB transaction) with TTL eviction (e.g., 24h).
- **Synchronous Auth+Capture vs Two-Step + Webhooks**: Some methods (3DS cards, async UPI) require `PENDING_ACTION` and asynchronous webhook completion before transitioning to `CAPTURED`. Adding a `PENDING` state to `ALLOWED_TRANSITIONS` cleanly supports async callbacks.
- **Retry Backoff & Circuit Breaker**: Production systems add exponential backoff with jitter on `TransientGatewayException` and wrap gateways with a circuit breaker so a degraded provider is skipped immediately by `GatewayRouterStrategy`.

---

## 6. Complexity & Interview Rapid-Fire Q&A

- **`IdempotencyStore` lookup/dedup**: $O(1)$ average `ConcurrentHashMap` lookup.
- **Routing (`LowestFeeRouterStrategy`)**: $O(G \log G)$ over $G$ registered gateways (typically $G \le 10$).
- **Worst-case Gateway Calls per Request**: $O(G \times (\text{maxRetries} + 1))$ when every gateway hits transient timeouts; $O(1)$ on normal success.

### Rapid-Fire Q&A
1. **Why validate *before* inserting into `IdempotencyStore`?**
   So a malformed request (e.g., typo in `upiVpa`) does not permanently poison that `idempotencyKey` if the client fixes validation errors or if validation is stateless.
2. **What if `authorize()` succeeds and `capture()` throws a transient error?**
   In production, either retry `capture()` idempotently using the `authRef`, or issue a `voidAuthorization` compensation before failing over to a second gateway so the user isn't left with a dangling card hold.
3. **Why use `fingerprint()` on `PaymentRequest` inside `IdempotencyStore`?**
   Prevents silent bugs or attacks where a client reuses an old `idempotencyKey` for a different amount/order and mistakenly gets back the old transaction receipt.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/89_payment_processing
javac -d /tmp/lld_classes/89_payment_processing /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/89_payment_processing/PaymentProcessingFramework.java
java -cp /tmp/lld_classes/89_payment_processing PaymentProcessingFramework
```
