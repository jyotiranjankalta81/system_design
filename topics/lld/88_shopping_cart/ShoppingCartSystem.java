import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe Shopping Cart & Composable Pricing/Promotion Engine (LLD 88).
 * Highlights:
 * - Composable DiscountRule chain (BOGO, Category %, Order %, Flat Threshold)
 * - Coupon validation (expiry via injectable Clock, min subtotal, stackable vs exclusive)
 * - Pluggable TaxStrategy & PricingStrategy
 * - Per-cart ReentrantReadWriteLock + immutable PriceBreakdown & CheckoutSnapshot
 */
public class ShoppingCartSystem {

    // ==================== Enums & Exceptions ====================

    public enum ProductCategory {
        ELECTRONICS, BOOKS, APPAREL, GROCERY
    }

    public static class CartException extends RuntimeException {
        public CartException(String message) { super(message); }
    }

    public static class InvalidCouponException extends CartException {
        public InvalidCouponException(String message) { super(message); }
    }

    // ==================== Core Domain Entities ====================

    public static final class Product {
        private final String productId;
        private final String name;
        private final ProductCategory category;
        private final BigDecimal unitPrice;

        public Product(String productId, String name, ProductCategory category, BigDecimal unitPrice) {
            this.productId = Objects.requireNonNull(productId, "productId");
            this.name = Objects.requireNonNull(name, "name");
            this.category = Objects.requireNonNull(category, "category");
            if (unitPrice == null || unitPrice.compareTo(BigDecimal.ZERO) < 0) {
                throw new IllegalArgumentException("unitPrice must be >= 0");
            }
            this.unitPrice = unitPrice.setScale(2, RoundingMode.HALF_UP);
        }

        public String getProductId() { return productId; }
        public String getName() { return name; }
        public ProductCategory getCategory() { return category; }
        public BigDecimal getUnitPrice() { return unitPrice; }
    }

    public static final class CartItem {
        private final Product product;
        private final int quantity;

        public CartItem(Product product, int quantity) {
            this.product = Objects.requireNonNull(product, "product");
            if (quantity <= 0) throw new IllegalArgumentException("quantity must be positive");
            this.quantity = quantity;
        }

        public Product getProduct() { return product; }
        public int getQuantity() { return quantity; }
        public BigDecimal getLineSubtotal() {
            return product.getUnitPrice().multiply(BigDecimal.valueOf(quantity)).setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static final class DiscountLine {
        private final String ruleName;
        private final BigDecimal amount;

        public DiscountLine(String ruleName, BigDecimal amount) {
            this.ruleName = Objects.requireNonNull(ruleName);
            this.amount = amount.setScale(2, RoundingMode.HALF_UP);
        }

        public String getRuleName() { return ruleName; }
        public BigDecimal getAmount() { return amount; }
    }

    /**
     * Immutable pricing snapshot. Safe to share across threads and store on completed orders.
     */
    public static final class PriceBreakdown {
        private final BigDecimal subtotal;
        private final List<DiscountLine> discounts;
        private final BigDecimal totalDiscount;
        private final BigDecimal discountedSubtotal;
        private final BigDecimal taxAmount;
        private final BigDecimal finalTotal;

        public PriceBreakdown(BigDecimal subtotal, List<DiscountLine> discounts,
                              BigDecimal totalDiscount, BigDecimal discountedSubtotal,
                              BigDecimal taxAmount, BigDecimal finalTotal) {
            this.subtotal = subtotal;
            this.discounts = Collections.unmodifiableList(new ArrayList<>(discounts));
            this.totalDiscount = totalDiscount;
            this.discountedSubtotal = discountedSubtotal;
            this.taxAmount = taxAmount;
            this.finalTotal = finalTotal;
        }

        public BigDecimal getSubtotal() { return subtotal; }
        public List<DiscountLine> getDiscounts() { return discounts; }
        public BigDecimal getTotalDiscount() { return totalDiscount; }
        public BigDecimal getDiscountedSubtotal() { return discountedSubtotal; }
        public BigDecimal getTaxAmount() { return taxAmount; }
        public BigDecimal getFinalTotal() { return finalTotal; }
    }

    public static final class CheckoutSnapshot {
        private final String orderId;
        private final String userId;
        private final List<CartItem> items;
        private final List<String> appliedCouponCodes;
        private final PriceBreakdown priceBreakdown;
        private final Instant checkedOutAt;

        public CheckoutSnapshot(String orderId, String userId, List<CartItem> items,
                                List<String> appliedCouponCodes, PriceBreakdown priceBreakdown,
                                Instant checkedOutAt) {
            this.orderId = orderId;
            this.userId = userId;
            this.items = Collections.unmodifiableList(new ArrayList<>(items));
            this.appliedCouponCodes = Collections.unmodifiableList(new ArrayList<>(appliedCouponCodes));
            this.priceBreakdown = priceBreakdown;
            this.checkedOutAt = checkedOutAt;
        }

        public String getOrderId() { return orderId; }
        public String getUserId() { return userId; }
        public List<CartItem> getItems() { return items; }
        public List<String> getAppliedCouponCodes() { return appliedCouponCodes; }
        public PriceBreakdown getPriceBreakdown() { return priceBreakdown; }
        public Instant getCheckedOutAt() { return checkedOutAt; }
    }

    // ==================== Discount Rules & Coupon Abstraction ====================

    public interface DiscountRule {
        String getName();
        int getPriority(); // lower value runs earlier
        /**
         * Computes discount amount (>= 0) given current items and remaining payable amount.
         */
        BigDecimal computeDiscount(List<CartItem> items, BigDecimal originalSubtotal, BigDecimal currentPayable);
    }

    public static final class BogoDiscountRule implements DiscountRule {
        private final String name;
        private final String targetProductId; // nullable -> applies to all in category
        private final ProductCategory targetCategory; // nullable -> any category
        private final int buyQty;
        private final int freeQty;

        public BogoDiscountRule(String name, String targetProductId, ProductCategory targetCategory,
                                int buyQty, int freeQty) {
            if (buyQty <= 0 || freeQty <= 0) throw new IllegalArgumentException("buyQty and freeQty must be > 0");
            this.name = Objects.requireNonNull(name);
            this.targetProductId = targetProductId;
            this.targetCategory = targetCategory;
            this.buyQty = buyQty;
            this.freeQty = freeQty;
        }

        @Override public String getName() { return name; }
        @Override public int getPriority() { return 10; }

        @Override
        public BigDecimal computeDiscount(List<CartItem> items, BigDecimal originalSubtotal, BigDecimal currentPayable) {
            BigDecimal discount = BigDecimal.ZERO;
            int bundleSize = buyQty + freeQty;
            for (CartItem item : items) {
                Product p = item.getProduct();
                boolean matchProduct = targetProductId == null || targetProductId.equals(p.getProductId());
                boolean matchCat = targetCategory == null || targetCategory == p.getCategory();
                if (matchProduct && matchCat) {
                    int freeUnits = (item.getQuantity() / bundleSize) * freeQty;
                    if (freeUnits > 0) {
                        discount = discount.add(p.getUnitPrice().multiply(BigDecimal.valueOf(freeUnits)));
                    }
                }
            }
            return discount.min(currentPayable).setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static final class CategoryPercentageDiscountRule implements DiscountRule {
        private final String name;
        private final ProductCategory category;
        private final BigDecimal percent; // e.g. 15 for 15%

        public CategoryPercentageDiscountRule(String name, ProductCategory category, BigDecimal percent) {
            this.name = Objects.requireNonNull(name);
            this.category = Objects.requireNonNull(category);
            if (percent.compareTo(BigDecimal.ZERO) < 0 || percent.compareTo(new BigDecimal("100")) > 0) {
                throw new IllegalArgumentException("percent must be 0..100");
            }
            this.percent = percent;
        }

        @Override public String getName() { return name; }
        @Override public int getPriority() { return 20; }

        @Override
        public BigDecimal computeDiscount(List<CartItem> items, BigDecimal originalSubtotal, BigDecimal currentPayable) {
            BigDecimal catSubtotal = BigDecimal.ZERO;
            for (CartItem item : items) {
                if (item.getProduct().getCategory() == category) {
                    catSubtotal = catSubtotal.add(item.getLineSubtotal());
                }
            }
            BigDecimal raw = catSubtotal.multiply(percent)
                    .divide(new BigDecimal("100"), 2, RoundingMode.HALF_UP);
            return raw.min(currentPayable);
        }
    }

    public static final class PercentageDiscountRule implements DiscountRule {
        private final String name;
        private final BigDecimal percent;

        public PercentageDiscountRule(String name, BigDecimal percent) {
            this.name = Objects.requireNonNull(name);
            if (percent.compareTo(BigDecimal.ZERO) < 0 || percent.compareTo(new BigDecimal("100")) > 0) {
                throw new IllegalArgumentException("percent must be 0..100");
            }
            this.percent = percent;
        }

        @Override public String getName() { return name; }
        @Override public int getPriority() { return 30; }

        @Override
        public BigDecimal computeDiscount(List<CartItem> items, BigDecimal originalSubtotal, BigDecimal currentPayable) {
            BigDecimal raw = currentPayable.multiply(percent)
                    .divide(new BigDecimal("100"), 2, RoundingMode.HALF_UP);
            return raw.min(currentPayable);
        }
    }

    public static final class ThresholdFlatDiscountRule implements DiscountRule {
        private final String name;
        private final BigDecimal minSubtotal;
        private final BigDecimal flatDiscount;

        public ThresholdFlatDiscountRule(String name, BigDecimal minSubtotal, BigDecimal flatDiscount) {
            this.name = Objects.requireNonNull(name);
            this.minSubtotal = Objects.requireNonNull(minSubtotal);
            this.flatDiscount = Objects.requireNonNull(flatDiscount);
        }

        @Override public String getName() { return name; }
        @Override public int getPriority() { return 40; }

        @Override
        public BigDecimal computeDiscount(List<CartItem> items, BigDecimal originalSubtotal, BigDecimal currentPayable) {
            if (originalSubtotal.compareTo(minSubtotal) >= 0) {
                return flatDiscount.min(currentPayable).setScale(2, RoundingMode.HALF_UP);
            }
            return BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
        }
    }

    public static final class Coupon {
        private final String code;
        private final DiscountRule rule;
        private final BigDecimal minCartSubtotal;
        private final Instant expiresAt;
        private final boolean stackable;

        public Coupon(String code, DiscountRule rule, BigDecimal minCartSubtotal,
                      Instant expiresAt, boolean stackable) {
            this.code = Objects.requireNonNull(code, "code");
            this.rule = Objects.requireNonNull(rule, "rule");
            this.minCartSubtotal = minCartSubtotal == null ? BigDecimal.ZERO : minCartSubtotal;
            this.expiresAt = Objects.requireNonNull(expiresAt, "expiresAt");
            this.stackable = stackable;
        }

        public String getCode() { return code; }
        public DiscountRule getRule() { return rule; }
        public BigDecimal getMinCartSubtotal() { return minCartSubtotal; }
        public Instant getExpiresAt() { return expiresAt; }
        public boolean isStackable() { return stackable; }

        public void validate(BigDecimal subtotal, Instant now) {
            if (!now.isBefore(expiresAt)) {
                throw new InvalidCouponException("Coupon " + code + " expired at " + expiresAt);
            }
            if (subtotal.compareTo(minCartSubtotal) < 0) {
                throw new InvalidCouponException(
                        "Coupon " + code + " requires minimum subtotal " + minCartSubtotal + ", got " + subtotal);
            }
        }
    }

    // ==================== Tax & Pricing Strategies (Strategy + Chain) ====================

    public interface TaxStrategy {
        BigDecimal calculateTax(List<CartItem> items, BigDecimal discountedSubtotal, BigDecimal originalSubtotal);
    }

    public static final class FlatRateTaxStrategy implements TaxStrategy {
        private final BigDecimal taxRatePercent;

        public FlatRateTaxStrategy(BigDecimal taxRatePercent) {
            this.taxRatePercent = Objects.requireNonNull(taxRatePercent);
        }

        @Override
        public BigDecimal calculateTax(List<CartItem> items, BigDecimal discountedSubtotal, BigDecimal originalSubtotal) {
            return discountedSubtotal.multiply(taxRatePercent)
                    .divide(new BigDecimal("100"), 2, RoundingMode.HALF_UP);
        }
    }

    public static final class CategoryTaxStrategy implements TaxStrategy {
        private final Map<ProductCategory, BigDecimal> categoryRates;
        private final BigDecimal defaultRate;

        public CategoryTaxStrategy(Map<ProductCategory, BigDecimal> categoryRates, BigDecimal defaultRate) {
            this.categoryRates = Collections.unmodifiableMap(new HashMap<>(categoryRates));
            this.defaultRate = Objects.requireNonNull(defaultRate);
        }

        @Override
        public BigDecimal calculateTax(List<CartItem> items, BigDecimal discountedSubtotal, BigDecimal originalSubtotal) {
            if (originalSubtotal.compareTo(BigDecimal.ZERO) == 0) {
                return BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
            }
            // Proportionally allocate discount across line items before computing per-category tax
            BigDecimal ratio = discountedSubtotal.divide(originalSubtotal, 8, RoundingMode.HALF_UP);
            BigDecimal totalTax = BigDecimal.ZERO;
            for (CartItem item : items) {
                BigDecimal rate = categoryRates.getOrDefault(item.getProduct().getCategory(), defaultRate);
                BigDecimal effectiveLine = item.getLineSubtotal().multiply(ratio);
                totalTax = totalTax.add(effectiveLine.multiply(rate).divide(new BigDecimal("100"), 6, RoundingMode.HALF_UP));
            }
            return totalTax.setScale(2, RoundingMode.HALF_UP);
        }
    }

    public interface PricingStrategy {
        PriceBreakdown calculate(List<CartItem> items, List<DiscountRule> activeRules, TaxStrategy taxStrategy);
    }

    public static final class ComposablePricingStrategy implements PricingStrategy {
        @Override
        public PriceBreakdown calculate(List<CartItem> items, List<DiscountRule> activeRules, TaxStrategy taxStrategy) {
            BigDecimal subtotal = BigDecimal.ZERO;
            for (CartItem item : items) {
                subtotal = subtotal.add(item.getLineSubtotal());
            }
            subtotal = subtotal.setScale(2, RoundingMode.HALF_UP);

            List<DiscountRule> ordered = new ArrayList<>(activeRules);
            ordered.sort(Comparator.comparingInt(DiscountRule::getPriority).thenComparing(DiscountRule::getName));

            BigDecimal remaining = subtotal;
            BigDecimal totalDiscount = BigDecimal.ZERO;
            List<DiscountLine> lines = new ArrayList<>();

            for (DiscountRule rule : ordered) {
                if (remaining.compareTo(BigDecimal.ZERO) <= 0) break;
                BigDecimal disc = rule.computeDiscount(items, subtotal, remaining);
                if (disc.compareTo(BigDecimal.ZERO) > 0) {
                    disc = disc.min(remaining).setScale(2, RoundingMode.HALF_UP);
                    lines.add(new DiscountLine(rule.getName(), disc));
                    totalDiscount = totalDiscount.add(disc);
                    remaining = remaining.subtract(disc);
                }
            }
            totalDiscount = totalDiscount.setScale(2, RoundingMode.HALF_UP);
            BigDecimal discountedSubtotal = remaining.setScale(2, RoundingMode.HALF_UP);
            BigDecimal tax = taxStrategy.calculateTax(items, discountedSubtotal, subtotal);
            BigDecimal finalTotal = discountedSubtotal.add(tax).setScale(2, RoundingMode.HALF_UP);

            return new PriceBreakdown(subtotal, lines, totalDiscount, discountedSubtotal, tax, finalTotal);
        }
    }

    // ==================== Thread-Safe ShoppingCart ====================

    public static final class ShoppingCart {
        private final String cartId;
        private final String userId;
        private final Clock clock;
        private PricingStrategy pricingStrategy;
        private TaxStrategy taxStrategy;

        private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
        private final Map<String, CartItem> items = new LinkedHashMap<>();
        private final List<DiscountRule> automaticPromotions = new ArrayList<>();
        private final Map<String, Coupon> appliedCoupons = new LinkedHashMap<>();

        public ShoppingCart(String cartId, String userId, Clock clock,
                            PricingStrategy pricingStrategy, TaxStrategy taxStrategy) {
            this.cartId = Objects.requireNonNull(cartId);
            this.userId = Objects.requireNonNull(userId);
            this.clock = Objects.requireNonNull(clock);
            this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
            this.taxStrategy = Objects.requireNonNull(taxStrategy);
        }

        public String getCartId() { return cartId; }
        public String getUserId() { return userId; }

        public void setTaxStrategy(TaxStrategy taxStrategy) {
            rwLock.writeLock().lock();
            try {
                this.taxStrategy = Objects.requireNonNull(taxStrategy);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void setPricingStrategy(PricingStrategy pricingStrategy) {
            rwLock.writeLock().lock();
            try {
                this.pricingStrategy = Objects.requireNonNull(pricingStrategy);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void addAutomaticPromotion(DiscountRule rule) {
            rwLock.writeLock().lock();
            try {
                automaticPromotions.add(Objects.requireNonNull(rule));
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void addItem(Product product, int quantity) {
            if (quantity <= 0) throw new IllegalArgumentException("quantity must be > 0");
            rwLock.writeLock().lock();
            try {
                CartItem existing = items.get(product.getProductId());
                int nextQty = existing == null ? quantity : existing.getQuantity() + quantity;
                items.put(product.getProductId(), new CartItem(product, nextQty));
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void updateQuantity(String productId, int newQuantity) {
            rwLock.writeLock().lock();
            try {
                CartItem existing = items.get(productId);
                if (existing == null) throw new CartException("Product not in cart: " + productId);
                if (newQuantity <= 0) {
                    items.remove(productId);
                } else {
                    items.put(productId, new CartItem(existing.getProduct(), newQuantity));
                }
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void removeItem(String productId) {
            rwLock.writeLock().lock();
            try {
                items.remove(productId);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void applyCoupon(Coupon coupon) {
            Objects.requireNonNull(coupon, "coupon");
            rwLock.writeLock().lock();
            try {
                if (appliedCoupons.containsKey(coupon.getCode())) {
                    throw new InvalidCouponException("Coupon already applied: " + coupon.getCode());
                }
                if (!coupon.isStackable() && !appliedCoupons.isEmpty()) {
                    throw new InvalidCouponException(
                            "Coupon " + coupon.getCode() + " is exclusive and cannot stack with existing coupons");
                }
                for (Coupon existing : appliedCoupons.values()) {
                    if (!existing.isStackable()) {
                        throw new InvalidCouponException(
                                "Existing exclusive coupon " + existing.getCode() + " prevents stacking");
                    }
                }
                BigDecimal subtotal = computeSubtotalLocked();
                coupon.validate(subtotal, clock.instant());
                appliedCoupons.put(coupon.getCode(), coupon);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void removeCoupon(String code) {
            rwLock.writeLock().lock();
            try {
                appliedCoupons.remove(code);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public PriceBreakdown previewPrice() {
            rwLock.readLock().lock();
            try {
                return computeBreakdownLocked();
            } finally {
                rwLock.readLock().unlock();
            }
        }

        /**
         * Atomically validates all applied coupons against current subtotal & clock,
         * creates an immutable CheckoutSnapshot, and clears the cart.
         */
        public CheckoutSnapshot checkout() {
            rwLock.writeLock().lock();
            try {
                if (items.isEmpty()) {
                    throw new CartException("Cannot checkout an empty cart");
                }
                Instant now = clock.instant();
                BigDecimal subtotal = computeSubtotalLocked();
                for (Coupon c : appliedCoupons.values()) {
                    c.validate(subtotal, now);
                }
                PriceBreakdown breakdown = computeBreakdownLocked();
                CheckoutSnapshot snapshot = new CheckoutSnapshot(
                        "ORD-" + UUID.randomUUID().toString().substring(0, 8),
                        userId,
                        new ArrayList<>(items.values()),
                        new ArrayList<>(appliedCoupons.keySet()),
                        breakdown,
                        now);
                items.clear();
                appliedCoupons.clear();
                return snapshot;
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public List<CartItem> getItemsSnapshot() {
            rwLock.readLock().lock();
            try {
                return Collections.unmodifiableList(new ArrayList<>(items.values()));
            } finally {
                rwLock.readLock().unlock();
            }
        }

        private BigDecimal computeSubtotalLocked() {
            BigDecimal sum = BigDecimal.ZERO;
            for (CartItem item : items.values()) {
                sum = sum.add(item.getLineSubtotal());
            }
            return sum.setScale(2, RoundingMode.HALF_UP);
        }

        private PriceBreakdown computeBreakdownLocked() {
            List<DiscountRule> rules = new ArrayList<>(automaticPromotions);
            for (Coupon c : appliedCoupons.values()) {
                rules.add(c.getRule());
            }
            return pricingStrategy.calculate(new ArrayList<>(items.values()), rules, taxStrategy);
        }
    }

    // ==================== Test Infrastructure & Self-Test Suite ====================

    static final class MutableClock extends Clock {
        private Instant instant;
        MutableClock(Instant initial) { this.instant = initial; }
        void advanceSeconds(long s) { this.instant = this.instant.plusSeconds(s); }
        @Override public java.time.ZoneId getZone() { return java.time.ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return instant; }
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError("CHECK FAILED: " + msg);
    }

    public static void main(String[] args) throws Exception {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-05T12:00:00Z"));
        Product book = new Product("P1", "DDIA Book", ProductCategory.BOOKS, new BigDecimal("50.00"));
        Product headphones = new Product("P2", "ANC Headphones", ProductCategory.ELECTRONICS, new BigDecimal("100.00"));
        Product tshirt = new Product("P3", "Cotton Tee", ProductCategory.APPAREL, new BigDecimal("25.00"));

        TaxStrategy taxStrategy = new CategoryTaxStrategy(
                Map.of(ProductCategory.BOOKS, new BigDecimal("0.00"),
                       ProductCategory.ELECTRONICS, new BigDecimal("10.00")),
                new BigDecimal("5.00"));

        ShoppingCart cart = new ShoppingCart("C1", "user1", clock,
                new ComposablePricingStrategy(), taxStrategy);

        // 1. Happy path + composable discounts (BOGO + Category % + Coupon Stacking)
        cart.addItem(book, 3);       // 3 * 50 = 150 -> BOGO buy 2 get 1 free saves 50
        cart.addItem(headphones, 1); // 100 -> 10% electronics promo saves 10
        cart.addItem(tshirt, 2);     // 50
        // Original subtotal = 150 + 100 + 50 = 300.00
        cart.addAutomaticPromotion(new BogoDiscountRule("Books B2G1", null, ProductCategory.BOOKS, 2, 1));
        cart.addAutomaticPromotion(new CategoryPercentageDiscountRule("Tech 10%", ProductCategory.ELECTRONICS, new BigDecimal("10")));

        Coupon stack1 = new Coupon("SAVE20",
                new ThresholdFlatDiscountRule("$20 off 200+", new BigDecimal("200.00"), new BigDecimal("20.00")),
                new BigDecimal("200.00"), Instant.parse("2026-12-06T00:00:00Z"), true);
        Coupon stack2 = new Coupon("EXTRA10",
                new PercentageDiscountRule("Extra 10%", new BigDecimal("10")),
                new BigDecimal("100.00"), Instant.parse("2026-12-06T00:00:00Z"), true);
        Coupon exclusive = new Coupon("VIP50",
                new ThresholdFlatDiscountRule("VIP $50", new BigDecimal("100.00"), new BigDecimal("50.00")),
                new BigDecimal("100.00"), Instant.parse("2026-12-06T00:00:00Z"), false);

        cart.applyCoupon(stack1);
        cart.applyCoupon(stack2);

        // Exclusive coupon cannot stack when stackable coupons exist
        boolean stackBlocked = false;
        try {
            cart.applyCoupon(exclusive);
        } catch (InvalidCouponException e) {
            stackBlocked = true;
        }
        check(stackBlocked, "Exclusive coupon must fail when another coupon is already applied");

        PriceBreakdown pb = cart.previewPrice();
        check(pb.getSubtotal().compareTo(new BigDecimal("300.00")) == 0, "Subtotal must be 300.00");
        // Priority order: BOGO(10): -50 (rem 250) -> Cat%(20): -10 (rem 240) -> Extra10%(30): -24 (rem 216) -> Flat20(40): -20 (rem 196)
        check(pb.getTotalDiscount().compareTo(new BigDecimal("104.00")) == 0,
                "Expected total discount 104.00, got " + pb.getTotalDiscount());
        check(pb.getDiscountedSubtotal().compareTo(new BigDecimal("196.00")) == 0,
                "Expected discounted subtotal 196.00, got " + pb.getDiscountedSubtotal());

        // 2. Expired coupon & min cart value checks
        Coupon expiredCoupon = new Coupon("OLD",
                new PercentageDiscountRule("5% off", new BigDecimal("5")),
                BigDecimal.ZERO, Instant.parse("2026-12-05T11:59:59Z"), true);
        boolean expiredBlocked = false;
        try {
            cart.applyCoupon(expiredCoupon);
        } catch (InvalidCouponException e) {
            expiredBlocked = true;
        }
        check(expiredBlocked, "Expired coupon must be rejected");

        // Advance clock past stack1/stack2 expiry -> checkout must catch expired coupon even if applied earlier!
        clock.advanceSeconds(13 * 3600);
        boolean checkoutExpiredBlocked = false;
        try {
            cart.checkout();
        } catch (InvalidCouponException e) {
            checkoutExpiredBlocked = true;
        }
        check(checkoutExpiredBlocked, "Checkout must re-validate coupon expiry");

        // Remove expired coupons, apply valid fresh coupon, checkout & verify immutable snapshot
        cart.removeCoupon("SAVE20");
        cart.removeCoupon("EXTRA10");
        Coupon fresh = new Coupon("FRESH15",
                new ThresholdFlatDiscountRule("$15 off", new BigDecimal("100.00"), new BigDecimal("15.00")),
                new BigDecimal("100.00"), clock.instant().plusSeconds(3600), true);
        cart.applyCoupon(fresh);
        CheckoutSnapshot snap = cart.checkout();
        check(snap.getItems().size() == 3, "Snapshot preserves 3 line items");
        check(cart.getItemsSnapshot().isEmpty(), "Cart cleared after checkout");

        // Mutating cart afterwards does NOT affect checkout snapshot
        cart.addItem(tshirt, 1);
        check(snap.getItems().size() == 3, "Snapshot remains immutable after post-checkout cart edits");

        // 3. Multi-threaded concurrency test: 12 writers adding/updating items while 6 readers preview prices
        ShoppingCart concCart = new ShoppingCart("C-CONC", "user2", clock,
                new ComposablePricingStrategy(), new FlatRateTaxStrategy(new BigDecimal("10.00")));
        ExecutorService pool = Executors.newFixedThreadPool(18);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();

        for (int w = 0; w < 12; w++) {
            futures.add(pool.submit(() -> {
                gate.await();
                for (int i = 0; i < 50; i++) {
                    concCart.addItem(tshirt, 1); // 12 * 50 = 600 total units
                }
                return null;
            }));
        }
        for (int r = 0; r < 6; r++) {
            futures.add(pool.submit(() -> {
                gate.await();
                for (int i = 0; i < 50; i++) {
                    PriceBreakdown b = concCart.previewPrice();
                    check(b.getFinalTotal().compareTo(b.getDiscountedSubtotal()) >= 0,
                            "Consistent read snapshot: final >= discountedSubtotal");
                }
                return null;
            }));
        }
        gate.countDown();
        pool.shutdown();
        check(pool.awaitTermination(10, TimeUnit.SECONDS), "Cart concurrency pool must finish cleanly");
        for (Future<?> f : futures) f.get();

        CheckoutSnapshot concOrder = concCart.checkout();
        check(concOrder.getItems().get(0).getQuantity() == 600,
                "Expected 600 shirts, got " + concOrder.getItems().get(0).getQuantity());
        check(concOrder.getPriceBreakdown().getSubtotal().compareTo(new BigDecimal("15000.00")) == 0,
                "600 * 25 = 15000.00");
        check(concOrder.getPriceBreakdown().getTaxAmount().compareTo(new BigDecimal("1500.00")) == 0,
                "10% tax = 1500.00");

        System.out.println("ShoppingCartSystem: ALL TESTS PASSED");
    }
}
