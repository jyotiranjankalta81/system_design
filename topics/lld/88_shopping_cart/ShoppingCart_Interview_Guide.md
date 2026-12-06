# Shopping Cart & Pricing/Promotion Engine — Low-Level Design Interview Guide

## 1. Clarifying Questions & Requirements

### Functional Requirements (FR)
1. **Cart Operations**: Add item (merge quantities if product already exists), update quantity (remove if $\le 0$), remove item, and inspect cart items.
2. **Composable Promotions & Discounts**: Support automatic promotions and coupon codes across multiple rule types:
   - Buy-X-Get-Y-Free (BOGO)
   - Category percentage discount
   - Order-wide percentage discount
   - Flat threshold discount (e.g., \$20 off orders $\ge \$200$)
3. **Coupon Validation & Stacking**: Validate expiry (`Clock`), minimum cart subtotal, duplicate application, and stackable vs. exclusive rules.
4. **Tax Calculation**: Support pluggable tax rules (flat tax or category-specific tax rates applied proportionally post-discount).
5. **Checkout Snapshot**: Produce an immutable `CheckoutSnapshot` + `PriceBreakdown` and clear the active cart atomically.

### Non-Functional Requirements (NFR) & Core Invariants
- **Monotonic Non-Negative Pricing**: Total discount can never exceed subtotal (`discountedSubtotal >= 0`).
- **Deterministic Discount Ordering**: Rules execute in explicit priority order (`BOGO (10) -> Category % (20) -> Order % (30) -> Flat Threshold (40)`), avoiding arbitrary map iteration order bugs.
- **Snapshot Immutability**: Mutations to the cart *after* `checkout()` must never alter previously generated `CheckoutSnapshot` or `PriceBreakdown` objects.
- **Thread Safety**: Concurrent reads (`previewPrice`) and writes (`addItem`, `applyCoupon`, `checkout`) on the same cart must observe consistent state.

---

## 2. Core Entities & Diagrams

### Class Diagram
```mermaid
classDiagram
    class Product {
        -String productId
        -String name
        -ProductCategory category
        -BigDecimal unitPrice
    }
    class CartItem {
        -Product product
        -int quantity
        +getLineSubtotal() BigDecimal
    }
    class Coupon {
        -String code
        -DiscountRule rule
        -BigDecimal minCartSubtotal
        -Instant expiresAt
        -boolean stackable
        +validate(BigDecimal, Instant) void
    }
    class DiscountRule {
        <<interface>>
        +getName() String
        +getPriority() int
        +computeDiscount(List~CartItem~, BigDecimal, BigDecimal) BigDecimal
    }
    class BogoDiscountRule
    class CategoryPercentageDiscountRule
    class PercentageDiscountRule
    class ThresholdFlatDiscountRule
    class TaxStrategy {
        <<interface>>
        +calculateTax(List~CartItem~, BigDecimal, BigDecimal) BigDecimal
    }
    class PricingStrategy {
        <<interface>>
        +calculate(List~CartItem~, List~DiscountRule~, TaxStrategy) PriceBreakdown
    }
    class ComposablePricingStrategy
    class PriceBreakdown {
        -BigDecimal subtotal
        -List~DiscountLine~ discounts
        -BigDecimal totalDiscount
        -BigDecimal discountedSubtotal
        -BigDecimal taxAmount
        -BigDecimal finalTotal
    }
    class CheckoutSnapshot {
        -String orderId
        -String userId
        -List~CartItem~ items
        -PriceBreakdown priceBreakdown
        -Instant checkedOutAt
    }
    class ShoppingCart {
        -ReentrantReadWriteLock rwLock
        -Map~String, CartItem~ items
        -List~DiscountRule~ automaticPromotions
        -Map~String, Coupon~ appliedCoupons
        +addItem(Product, int) void
        +applyCoupon(Coupon) void
        +previewPrice() PriceBreakdown
        +checkout() CheckoutSnapshot
    }

    CartItem --> Product
    Coupon --> DiscountRule
    DiscountRule <|.. BogoDiscountRule
    DiscountRule <|.. CategoryPercentageDiscountRule
    DiscountRule <|.. PercentageDiscountRule
    DiscountRule <|.. ThresholdFlatDiscountRule
    PricingStrategy <|.. ComposablePricingStrategy
    ShoppingCart "1" *-- "*" CartItem
    ShoppingCart --> PricingStrategy
    ShoppingCart --> TaxStrategy
    ShoppingCart ..> CheckoutSnapshot
    CheckoutSnapshot --> PriceBreakdown
```

---

## 3. SOLID Principles & Design Patterns Applied

| Principle / Pattern | Concrete Mapping | Why It Matters |
|---|---|---|
| **Strategy + Chain of Responsibility (OCP)** | `PricingStrategy` orchestrates a priority-ordered list of `DiscountRule`s followed by `TaxStrategy`. | New promo types (e.g., Tiered Volume Discount, Free Shipping) plug in as new `DiscountRule` classes without altering `ShoppingCart`. |
| **Immutable Value Object Pattern** | `CartItem`, `DiscountLine`, `PriceBreakdown`, `CheckoutSnapshot` | Guarantees thread-safe sharing and prevents post-checkout cart edits or price drift from mutating historical orders. |
| **Single Responsibility (SRP)** | `ShoppingCart` manages cart state & locking; `Coupon` encapsulates eligibility; `ComposablePricingStrategy` handles discount chaining; `TaxStrategy` computes tax. | Clean separation between state mutation and pure pricing calculation. |
| **Dependency Inversion (DIP)** | `ShoppingCart` depends on `PricingStrategy`, `TaxStrategy`, and `Clock` interfaces. | Allows deterministic expiry testing via `MutableClock` and swapping tax jurisdictions (US vs EU VAT) at runtime. |

---

## 4. Thread Safety, Concurrency & Snapshot Consistency

1. **Per-Cart `ReentrantReadWriteLock`**:
   - Mutating operations (`addItem`, `updateQuantity`, `removeItem`, `applyCoupon`, `checkout`) acquire `rwLock.writeLock()`.
   - Read-only operations (`previewPrice`, `getItemsSnapshot`) acquire `rwLock.readLock()`, allowing multiple concurrent UI price previews when no write is in progress while guaranteeing linearizable reads against writes.
2. **Double Validation on `checkout()`**:
   - Even if a coupon was valid when applied (`applyCoupon`), time may pass or items may be removed before `checkout()`. Under `writeLock`, `checkout()` recomputes subtotal and re-validates every applied `Coupon` against `clock.instant()` before producing `CheckoutSnapshot` and clearing the cart.
3. **Proportional Post-Discount Tax Allocation**:
   - In `CategoryTaxStrategy`, books (0% tax) and electronics (10% tax) have different tax rates. Order-level discounts are allocated proportionally (`discountedSubtotal / originalSubtotal`) across items so tax is never overcharged on pre-discount amounts.

---

## 5. Extensibility & Trade-offs

- **Discount Rule Ordering vs. Customer-Optimal Selection**: Priority-ordered chaining is predictable and fast ($O(R \log R + I)$), whereas finding the permutation of non-stackable coupons that maximizes customer savings requires evaluating candidate subsets (typically small, $K \le 5$).
- **Price Snapshotting vs Live Catalog Price**: `CartItem` holds a reference to `Product` (immutable unit price snapshot). In production, `checkout()` refreshes catalog prices from Inventory/Pricing service and warns the user if `unitPrice` changed while sitting in the cart.
- **Cross-Cart Inventory Reservation**: Cart addition does *not* reserve warehouse stock (unlike Movie Ticket holds); stock deduction happens at checkout via Inventory Service.

---

## 6. Complexity & Interview Rapid-Fire Q&A

- **`addItem` / `removeItem`**: $O(1)$ map update under `writeLock`.
- **`previewPrice` / `checkout`**: $O(I + R \log R + I \cdot R)$ where $I$ is distinct cart items and $R$ is active discount rules (typically $R < 10$).
- **Space**: $O(I + R)$ per active cart.

### Rapid-Fire Q&A
1. **Why apply BOGO before percentage/flat discounts?**
   Priority `10 -> 20 -> 30 -> 40` prevents a user from getting a percentage discount *on top of* the free BOGO item's full price, and ensures threshold checks evaluate against `originalSubtotal` or remaining payable consistently.
2. **Why `ReentrantReadWriteLock` instead of `synchronized`?**
   Multiple concurrent `previewPrice` / cart badge reads can execute in parallel without blocking each other, while `writeLock` enforces exclusive access during checkout or item updates.
3. **How do you prevent floating-point rounding discrepancies on tax/discounts?**
   Use `BigDecimal` with explicit `RoundingMode.HALF_UP` and scale `2` at each monetary boundary, and allocate discounts via `min(discount, currentPayable)` so the total never goes negative.

---

## 7. Compile & Run

```bash
mkdir -p /tmp/lld_classes/88_shopping_cart
javac -d /tmp/lld_classes/88_shopping_cart /Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/88_shopping_cart/ShoppingCartSystem.java
java -cp /tmp/lld_classes/88_shopping_cart ShoppingCartSystem
```
