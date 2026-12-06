"""Low-Level Design (LLD) reference implementation for an Amazon-style E-Commerce System
covering Catalog & Buy Box, Inverted-Index Search, Shopping Cart (with Guest Merge &
Price-Drift Detection), Promo Strategy Engine, and Idempotent Saga Checkout.

Demonstrates:
- Heterogeneous product catalog with Buy Box selection (`Product.get_buy_box_offer`)
- Lightweight in-memory inverted-index search with faceted filtering (`category`, `max_price`)
- Shopping Cart (`CartService`) with:
  - Guest -> User cart merge preserving max/capped quantities and handling tombstones
  - Live price-drift & stock-availability validation (`CartValidationResult`)
- Extensible Promo Engine (`PromoStrategy`: Percentage, Threshold Flat Discount)
- `CheckoutOrchestrator` with:
  - `Idempotency-Key` state machine (`IN_PROGRESS`, `COMPLETED`, `FAILED`) + payload hash check
  - Short-lived `PriceLockToken` verification
  - 2-Phase Saga: `ReserveInventory -> AuthorizePayment -> PersistOrder` with automatic
    compensating release on payment failure
- Thread-safe concurrent checkout test verifying zero overselling and idempotent retries.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Exceptions
# ---------------------------------------------------------------------------

class EcommerceError(Exception):
    """Base error for e-commerce operations."""


class ProductNotFoundError(EcommerceError):
    """Raised when a product or SKU does not exist."""


class CartLimitExceededError(EcommerceError):
    """Raised when cart SKU count or per-SKU quantity limit is exceeded."""


class PriceChangedError(EcommerceError):
    """Raised when live price drifted or price lock expired before confirmation."""


class InsufficientStockError(EcommerceError):
    """Raised when one or more cart items cannot be reserved."""


class PaymentDeclinedError(EcommerceError):
    """Raised when payment authorization fails."""


class IdempotencyConflictError(EcommerceError):
    """Raised on concurrent in-flight duplicate or mismatched payload for same key."""


# ---------------------------------------------------------------------------
# 2. Catalog, Buy Box & Search
# ---------------------------------------------------------------------------

@dataclass
class SellerOffer:
    seller_id: str
    sku_id: str
    price_cents: int
    shipping_cents: int
    seller_rating: float  # 0.0 to 5.0
    prime_eligible: bool
    active: bool = True

    @property
    def landed_price_cents(self) -> int:
        return self.price_cents + self.shipping_cents


@dataclass
class Product:
    product_id: str
    title: str
    brand: str
    category: str
    attributes: Dict[str, Any] = field(default_factory=dict)
    offers: List[SellerOffer] = field(default_factory=list)
    version: int = 1

    def get_buy_box_offer(self, inventory: "InventoryGateway") -> Optional[SellerOffer]:
        """Select the winning Buy Box offer among active, in-stock offers."""
        eligible: List[Tuple[Tuple[int, int, float], SellerOffer]] = []
        for offer in self.offers:
            if not offer.active:
                continue
            if inventory.get_available(offer.sku_id) <= 0:
                continue
            # Lower landed price wins; tie-break by Prime eligibility and higher rating
            score = (
                offer.landed_price_cents,
                0 if offer.prime_eligible else 1,
                -offer.seller_rating,
            )
            eligible.append((score, offer))
        if not eligible:
            return None
        eligible.sort(key=lambda pair: pair[0])
        return eligible[0][1]


class CatalogService:
    """Thread-safe product catalog with simple inverted-index search."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._products: Dict[str, Product] = {}
        self._sku_to_product: Dict[str, Tuple[Product, SellerOffer]] = {}
        self._inverted_index: Dict[str, Set[str]] = {}

    @staticmethod
    def _tokenize(text: str) -> List[str]:
        return [tok.strip(".,!?-").lower() for tok in text.split() if tok.strip(".,!?-")]

    def upsert_product(self, product: Product) -> None:
        with self._lock:
            self._products[product.product_id] = product
            for offer in product.offers:
                self._sku_to_product[offer.sku_id] = (product, offer)
            tokens = self._tokenize(f"{product.title} {product.brand} {product.category}")
            for tok in tokens:
                self._inverted_index.setdefault(tok, set()).add(product.product_id)

    def update_offer_price(self, sku_id: str, new_price_cents: int) -> None:
        with self._lock:
            if sku_id not in self._sku_to_product:
                raise ProductNotFoundError(f"Unknown SKU: {sku_id}")
            product, offer = self._sku_to_product[sku_id]
            offer.price_cents = new_price_cents
            product.version += 1

    def get_sku(self, sku_id: str) -> Tuple[Product, SellerOffer]:
        with self._lock:
            if sku_id not in self._sku_to_product:
                raise ProductNotFoundError(f"Unknown SKU: {sku_id}")
            return self._sku_to_product[sku_id]

    def get_product(self, product_id: str) -> Product:
        with self._lock:
            if product_id not in self._products:
                raise ProductNotFoundError(f"Unknown Product: {product_id}")
            return self._products[product_id]

    def search(
        self,
        query: str,
        inventory: "InventoryGateway",
        category: Optional[str] = None,
        max_price_cents: Optional[int] = None,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        with self._lock:
            tokens = self._tokenize(query)
            if not tokens:
                candidate_ids = set(self._products.keys())
            else:
                sets = [self._inverted_index.get(t, set()) for t in tokens]
                candidate_ids = set.intersection(*sets) if sets else set()

            results: List[Dict[str, Any]] = []
            for pid in candidate_ids:
                prod = self._products[pid]
                if category and prod.category.lower() != category.lower():
                    continue
                buy_box = prod.get_buy_box_offer(inventory)
                if buy_box is None:
                    continue
                if max_price_cents is not None and buy_box.price_cents > max_price_cents:
                    continue
                results.append(
                    {
                        "product_id": prod.product_id,
                        "title": prod.title,
                        "brand": prod.brand,
                        "category": prod.category,
                        "buy_box_sku": buy_box.sku_id,
                        "price_cents": buy_box.price_cents,
                        "prime": buy_box.prime_eligible,
                    }
                )
            results.sort(key=lambda r: r["price_cents"])
            return results[:limit]


# ---------------------------------------------------------------------------
# 3. Inventory & Payment Gateways (Collaborators for Checkout Saga)
# ---------------------------------------------------------------------------

class InventoryGateway:
    """Thread-safe inventory service supporting TTL reservations."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._available: Dict[str, int] = {}
        self._reservations: Dict[str, Dict[str, int]] = {}  # reservation_id -> {sku: qty}

    def set_stock(self, sku_id: str, qty: int) -> None:
        with self._lock:
            self._available[sku_id] = qty

    def get_available(self, sku_id: str) -> int:
        with self._lock:
            return self._available.get(sku_id, 0)

    def reserve(self, reservation_id: str, items: Dict[str, int]) -> None:
        """Atomically reserve all requested SKUs or fail without partial reservation."""
        with self._lock:
            if reservation_id in self._reservations:
                return  # Idempotent replay
            for sku_id, qty in items.items():
                if qty <= 0:
                    raise ValueError("Reservation quantity must be positive")
                if self._available.get(sku_id, 0) < qty:
                    raise InsufficientStockError(
                        f"Insufficient stock for {sku_id}: requested {qty}, "
                        f"available {self._available.get(sku_id, 0)}"
                    )
            for sku_id, qty in items.items():
                self._available[sku_id] -= qty
            self._reservations[reservation_id] = dict(items)

    def release(self, reservation_id: str) -> bool:
        """Compensating action: restore reserved stock if checkout fails."""
        with self._lock:
            held = self._reservations.pop(reservation_id, None)
            if held is None:
                return False
            for sku_id, qty in held.items():
                self._available[sku_id] = self._available.get(sku_id, 0) + qty
            return True

    def confirm(self, reservation_id: str) -> bool:
        """Finalize reservation once order is durably committed."""
        with self._lock:
            return self._reservations.pop(reservation_id, None) is not None


class PaymentGateway:
    """Idempotent payment authorization service."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tx_by_key: Dict[str, str] = {}
        self.charge_count: int = 0

    def authorize(
        self,
        idempotency_key: str,
        amount_cents: int,
        force_decline: bool = False,
    ) -> str:
        with self._lock:
            if idempotency_key in self._tx_by_key:
                return self._tx_by_key[idempotency_key]
            if force_decline or amount_cents <= 0:
                raise PaymentDeclinedError("Payment authorization declined by issuer")
            tx_id = f"pay_{uuid.uuid4().hex[:12]}"
            self._tx_by_key[idempotency_key] = tx_id
            self.charge_count += 1
            return tx_id


# ---------------------------------------------------------------------------
# 4. Shopping Cart Service (AP + Guest Merge + Price Drift Detection)
# ---------------------------------------------------------------------------

@dataclass
class CartItem:
    sku_id: str
    seller_id: str
    quantity: int
    snapshot_price_cents: int
    updated_at_ms: int


@dataclass
class Cart:
    owner_id: str
    items: Dict[str, CartItem] = field(default_factory=dict)
    tombstones_ms: Dict[str, int] = field(default_factory=dict)
    version: int = 1


@dataclass
class PriceDriftNotice:
    sku_id: str
    old_price_cents: int
    new_price_cents: int


@dataclass
class CartValidationResult:
    valid: bool
    live_subtotal_cents: int
    price_drifts: List[PriceDriftNotice]
    out_of_stock_skus: Dict[str, Tuple[int, int]]  # sku -> (requested, available)


class CartService:
    MAX_DISTINCT_SKUS = 50
    MAX_QTY_PER_SKU = 20

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._carts: Dict[str, Cart] = {}

    def _get_or_create(self, owner_id: str) -> Cart:
        if owner_id not in self._carts:
            self._carts[owner_id] = Cart(owner_id=owner_id)
        return self._carts[owner_id]

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    def add_item(
        self,
        owner_id: str,
        sku_id: str,
        seller_id: str,
        quantity: int,
        snapshot_price_cents: int,
        timestamp_ms: Optional[int] = None,
    ) -> Cart:
        if quantity <= 0:
            raise ValueError("Quantity must be positive")
        ts = timestamp_ms if timestamp_ms is not None else self._now_ms()
        with self._lock:
            cart = self._get_or_create(owner_id)
            if sku_id not in cart.items and len(cart.items) >= self.MAX_DISTINCT_SKUS:
                raise CartLimitExceededError("Cart max distinct SKUs reached")

            existing = cart.items.get(sku_id)
            new_qty = (existing.quantity if existing else 0) + quantity
            if new_qty > self.MAX_QTY_PER_SKU:
                raise CartLimitExceededError(f"Max quantity per SKU is {self.MAX_QTY_PER_SKU}")

            cart.items[sku_id] = CartItem(
                sku_id=sku_id,
                seller_id=seller_id,
                quantity=new_qty,
                snapshot_price_cents=snapshot_price_cents,
                updated_at_ms=ts,
            )
            cart.tombstones_ms.pop(sku_id, None)
            cart.version += 1
            return cart

    def remove_item(self, owner_id: str, sku_id: str, timestamp_ms: Optional[int] = None) -> Cart:
        ts = timestamp_ms if timestamp_ms is not None else self._now_ms()
        with self._lock:
            cart = self._get_or_create(owner_id)
            cart.items.pop(sku_id, None)
            cart.tombstones_ms[sku_id] = ts
            cart.version += 1
            return cart

    def clear_cart(self, owner_id: str) -> None:
        with self._lock:
            if owner_id in self._carts:
                self._carts[owner_id].items.clear()
                self._carts[owner_id].version += 1

    def get_cart(self, owner_id: str) -> Cart:
        with self._lock:
            return self._get_or_create(owner_id)

    def merge_guest_cart(self, guest_id: str, user_id: str) -> Cart:
        """Merge guest cart into authenticated user cart using tombstone-aware union."""
        with self._lock:
            guest = self._carts.get(guest_id)
            user = self._get_or_create(user_id)
            if not guest or not guest.items:
                return user

            for sku_id, g_item in guest.items.items():
                user_deleted_at = user.tombstones_ms.get(sku_id, -1)
                if user_deleted_at > g_item.updated_at_ms:
                    # User deliberately deleted this SKU more recently than guest added it
                    continue
                if sku_id in user.items:
                    u_item = user.items[sku_id]
                    merged_qty = min(self.MAX_QTY_PER_SKU, u_item.quantity + g_item.quantity)
                    u_item.quantity = merged_qty
                    if g_item.updated_at_ms >= u_item.updated_at_ms:
                        u_item.snapshot_price_cents = g_item.snapshot_price_cents
                        u_item.updated_at_ms = g_item.updated_at_ms
                else:
                    if len(user.items) < self.MAX_DISTINCT_SKUS:
                        user.items[sku_id] = CartItem(
                            sku_id=g_item.sku_id,
                            seller_id=g_item.seller_id,
                            quantity=min(self.MAX_QTY_PER_SKU, g_item.quantity),
                            snapshot_price_cents=g_item.snapshot_price_cents,
                            updated_at_ms=g_item.updated_at_ms,
                        )
            user.version += 1
            # Clear guest cart so repeated merge calls are idempotent
            guest.items.clear()
            return user

    def validate_cart(
        self,
        owner_id: str,
        catalog: CatalogService,
        inventory: InventoryGateway,
    ) -> CartValidationResult:
        with self._lock:
            cart = self._get_or_create(owner_id)
            drifts: List[PriceDriftNotice] = []
            oos: Dict[str, Tuple[int, int]] = {}
            subtotal = 0

            for sku_id, item in cart.items.items():
                _, offer = catalog.get_sku(sku_id)
                if offer.price_cents != item.snapshot_price_cents:
                    drifts.append(
                        PriceDriftNotice(
                            sku_id=sku_id,
                            old_price_cents=item.snapshot_price_cents,
                            new_price_cents=offer.price_cents,
                        )
                    )
                avail = inventory.get_available(sku_id)
                if avail < item.quantity:
                    oos[sku_id] = (item.quantity, avail)
                subtotal += offer.price_cents * item.quantity

            valid = len(cart.items) > 0 and len(oos) == 0
            return CartValidationResult(
                valid=valid,
                live_subtotal_cents=subtotal,
                price_drifts=drifts,
                out_of_stock_skus=oos,
            )


# ---------------------------------------------------------------------------
# 5. Promo Strategy Engine
# ---------------------------------------------------------------------------

class PromoStrategy(ABC):
    @abstractmethod
    def calculate_discount_cents(self, subtotal_cents: int) -> int:
        """Compute discount in cents for a given subtotal."""


class PercentagePromo(PromoStrategy):
    def __init__(self, percent: int, max_discount_cents: int) -> None:
        self.percent = percent
        self.max_discount_cents = max_discount_cents

    def calculate_discount_cents(self, subtotal_cents: int) -> int:
        raw = (subtotal_cents * self.percent) // 100
        return min(raw, self.max_discount_cents)


class ThresholdFlatPromo(PromoStrategy):
    def __init__(self, min_subtotal_cents: int, flat_discount_cents: int) -> None:
        self.min_subtotal_cents = min_subtotal_cents
        self.flat_discount_cents = flat_discount_cents

    def calculate_discount_cents(self, subtotal_cents: int) -> int:
        if subtotal_cents >= self.min_subtotal_cents:
            return min(subtotal_cents, self.flat_discount_cents)
        return 0


# ---------------------------------------------------------------------------
# 6. Checkout Orchestrator (Price Lock + Idempotency + 2-Phase Saga)
# ---------------------------------------------------------------------------

class IdempotencyState(Enum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


@dataclass
class OrderLineItem:
    """Immutable purchase-time snapshot (never references mutable catalog)."""

    sku_id: str
    title: str
    seller_id: str
    quantity: int
    unit_price_cents: int


@dataclass
class Order:
    order_id: str
    owner_id: str
    items: List[OrderLineItem]
    subtotal_cents: int
    discount_cents: int
    total_cents: int
    payment_tx_id: str
    status: str = "CONFIRMED"


@dataclass
class CheckoutPreview:
    preview_token: str
    owner_id: str
    items_snapshot: List[OrderLineItem]
    subtotal_cents: int
    discount_cents: int
    total_cents: int
    price_drifts: List[PriceDriftNotice]
    expires_at_ms: int


@dataclass
class IdempotencyRecord:
    key: str
    request_hash: str
    state: IdempotencyState
    order: Optional[Order] = None
    error_message: Optional[str] = None


class CheckoutOrchestrator:
    def __init__(
        self,
        catalog: CatalogService,
        cart: CartService,
        inventory: InventoryGateway,
        payment: PaymentGateway,
        promos: Optional[Dict[str, PromoStrategy]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self._catalog = catalog
        self._cart = cart
        self._inventory = inventory
        self._payment = payment
        self._promos = promos or {}
        self._previews: Dict[str, CheckoutPreview] = {}
        self._idempotency: Dict[str, IdempotencyRecord] = {}
        self.orders: Dict[str, Order] = {}
        self.outbox_events: List[Dict[str, Any]] = []

    def preview(
        self,
        owner_id: str,
        promo_code: Optional[str] = None,
        ttl_ms: int = 600_000,
    ) -> CheckoutPreview:
        validation = self._cart.validate_cart(owner_id, self._catalog, self._inventory)
        if validation.out_of_stock_skus:
            raise InsufficientStockError(f"Out of stock items: {validation.out_of_stock_skus}")
        cart = self._cart.get_cart(owner_id)
        if not cart.items:
            raise EcommerceError("Cannot preview empty cart")

        line_items: List[OrderLineItem] = []
        for sku_id, c_item in cart.items.items():
            product, offer = self._catalog.get_sku(sku_id)
            line_items.append(
                OrderLineItem(
                    sku_id=sku_id,
                    title=product.title,
                    seller_id=offer.seller_id,
                    quantity=c_item.quantity,
                    unit_price_cents=offer.price_cents,
                )
            )

        discount = 0
        if promo_code and promo_code in self._promos:
            discount = self._promos[promo_code].calculate_discount_cents(validation.live_subtotal_cents)
        total = max(0, validation.live_subtotal_cents - discount)

        token = f"chk_{uuid.uuid4().hex[:12]}"
        preview_obj = CheckoutPreview(
            preview_token=token,
            owner_id=owner_id,
            items_snapshot=line_items,
            subtotal_cents=validation.live_subtotal_cents,
            discount_cents=discount,
            total_cents=total,
            price_drifts=validation.price_drifts,
            expires_at_ms=int(time.time() * 1000) + ttl_ms,
        )
        with self._lock:
            self._previews[token] = preview_obj
        return preview_obj

    def confirm(
        self,
        owner_id: str,
        preview_token: str,
        idempotency_key: str,
        expected_total_cents: int,
        force_payment_decline: bool = False,
    ) -> Order:
        payload_hash = hashlib.sha256(
            json.dumps(
                {
                    "owner_id": owner_id,
                    "preview_token": preview_token,
                    "expected_total_cents": expected_total_cents,
                },
                sort_keys=True,
            ).encode()
        ).hexdigest()

        # Phase 0: Check Idempotency Gate
        with self._lock:
            existing = self._idempotency.get(idempotency_key)
            if existing is not None:
                if existing.request_hash != payload_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different payload")
                if existing.state == IdempotencyState.COMPLETED and existing.order is not None:
                    return existing.order
                if existing.state == IdempotencyState.IN_PROGRESS:
                    raise IdempotencyConflictError("Checkout request already in progress")
                if existing.state == IdempotencyState.FAILED:
                    raise EcommerceError(existing.error_message or "Previous attempt failed")

            preview = self._previews.get(preview_token)
            if preview is None or preview.owner_id != owner_id:
                raise EcommerceError("Invalid checkout preview token")
            if int(time.time() * 1000) > preview.expires_at_ms:
                raise PriceChangedError("Checkout price lock expired; please refresh preview")
            if preview.total_cents != expected_total_cents:
                raise PriceChangedError(
                    f"Expected {expected_total_cents}, locked preview is {preview.total_cents}"
                )

            self._idempotency[idempotency_key] = IdempotencyRecord(
                key=idempotency_key,
                request_hash=payload_hash,
                state=IdempotencyState.IN_PROGRESS,
            )

        # Phase 1: Reserve Inventory BEFORE Payment Authorization
        items_to_reserve = {li.sku_id: li.quantity for li in preview.items_snapshot}
        try:
            self._inventory.reserve(idempotency_key, items_to_reserve)
        except Exception as exc:
            with self._lock:
                self._idempotency[idempotency_key].state = IdempotencyState.FAILED
                self._idempotency[idempotency_key].error_message = str(exc)
            raise

        # Phase 2: Authorize Payment (compensate inventory on failure!)
        try:
            tx_id = self._payment.authorize(
                idempotency_key=idempotency_key,
                amount_cents=preview.total_cents,
                force_decline=force_payment_decline,
            )
        except Exception as exc:
            self._inventory.release(idempotency_key)
            with self._lock:
                self._idempotency[idempotency_key].state = IdempotencyState.FAILED
                self._idempotency[idempotency_key].error_message = str(exc)
            raise

        # Phase 3: Commit Order + Outbox Event + Confirm Reservation
        order = Order(
            order_id=f"ord_{uuid.uuid4().hex[:10]}",
            owner_id=owner_id,
            items=list(preview.items_snapshot),
            subtotal_cents=preview.subtotal_cents,
            discount_cents=preview.discount_cents,
            total_cents=preview.total_cents,
            payment_tx_id=tx_id,
        )
        self._inventory.confirm(idempotency_key)
        self._cart.clear_cart(owner_id)
        with self._lock:
            self.orders[order.order_id] = order
            self.outbox_events.append(
                {
                    "event_type": "OrderConfirmed",
                    "order_id": order.order_id,
                    "owner_id": owner_id,
                    "total_cents": order.total_cents,
                }
            )
            self._idempotency[idempotency_key].state = IdempotencyState.COMPLETED
            self._idempotency[idempotency_key].order = order
        return order


# ---------------------------------------------------------------------------
# 7. Verification Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    inventory = InventoryGateway()
    catalog = CatalogService()
    payment = PaymentGateway()
    cart = CartService()

    # Setup products with multi-seller Buy Box
    headphones = Product(
        product_id="P100",
        title="Sony WH-1000XM5 Wireless Headphones",
        brand="Sony",
        category="Electronics",
        attributes={"bluetooth": "5.2", "anc": True},
        offers=[
            SellerOffer("seller_thirdparty", "SKU-XM5-BLK", price_cents=31000, shipping_cents=500, seller_rating=4.5, prime_eligible=False),
            SellerOffer("seller_amazon", "SKU-XM5-BLK-AMZ", price_cents=29900, shipping_cents=0, seller_rating=4.9, prime_eligible=True),
        ],
    )
    catalog.upsert_product(headphones)
    inventory.set_stock("SKU-XM5-BLK", 10)
    inventory.set_stock("SKU-XM5-BLK-AMZ", 5)

    # Test 1: Buy Box & Search
    results = catalog.search("wireless headphones", inventory, category="Electronics", max_price_cents=35000)
    assert len(results) == 1
    assert results[0]["buy_box_sku"] == "SKU-XM5-BLK-AMZ"
    assert results[0]["price_cents"] == 29900

    # Test 2: Guest Cart -> User Cart Merge + Tombstone Respect
    cart.add_item("guest_1", "SKU-XM5-BLK-AMZ", "seller_amazon", 1, 29900, timestamp_ms=1000)
    cart.add_item("user_42", "SKU-XM5-BLK-AMZ", "seller_amazon", 1, 29900, timestamp_ms=1100)
    merged = cart.merge_guest_cart("guest_1", "user_42")
    assert merged.items["SKU-XM5-BLK-AMZ"].quantity == 2
    assert len(cart.get_cart("guest_1").items) == 0  # idempotent merge

    # Test 3: Price Drift Detection
    catalog.update_offer_price("SKU-XM5-BLK-AMZ", 27900)  # Price drop!
    validation = cart.validate_cart("user_42", catalog, inventory)
    assert validation.valid is True
    assert len(validation.price_drifts) == 1
    assert validation.price_drifts[0].old_price_cents == 29900
    assert validation.price_drifts[0].new_price_cents == 27900

    # Test 4: Promo + Saga Payment Failure Compensation + Idempotent Success
    orchestrator = CheckoutOrchestrator(
        catalog=catalog,
        cart=cart,
        inventory=inventory,
        payment=payment,
        promos={"SAVE10": PercentagePromo(percent=10, max_discount_cents=10_000)},
    )
    preview = orchestrator.preview("user_42", promo_code="SAVE10")
    # 2 * 27900 = 55800; 10% off = 5580 -> total = 50220
    assert preview.total_cents == 50220

    # 4a: Payment decline MUST restore inventory
    declined = False
    try:
        orchestrator.confirm("user_42", preview.preview_token, "idem-fail-1", preview.total_cents, force_payment_decline=True)
    except PaymentDeclinedError:
        declined = True
    assert declined
    assert inventory.get_available("SKU-XM5-BLK-AMZ") == 5, "Stock must be restored after payment failure"

    # 4b: Successful checkout + duplicate retry with same Idempotency-Key
    order1 = orchestrator.confirm("user_42", preview.preview_token, "idem-ok-1", preview.total_cents)
    order2 = orchestrator.confirm("user_42", preview.preview_token, "idem-ok-1", preview.total_cents)
    assert order1.order_id == order2.order_id
    assert payment.charge_count == 1, "Idempotent retry must never double-charge"
    assert inventory.get_available("SKU-XM5-BLK-AMZ") == 3
    assert len(cart.get_cart("user_42").items) == 0
    assert len(orchestrator.outbox_events) == 1

    # Test 5: Concurrent Checkout Race (5 users trying to buy 1 unit each when 2 units remain)
    inventory.set_stock("SKU-XM5-BLK-AMZ", 2)
    successes: List[Order] = []
    failures: List[Exception] = []
    race_lock = threading.Lock()
    barrier = threading.Barrier(5)

    def _buyer(idx: int) -> None:
        uid = f"race_user_{idx}"
        cart.add_item(uid, "SKU-XM5-BLK-AMZ", "seller_amazon", 1, 27900)
        pv = orchestrator.preview(uid)
        barrier.wait()
        try:
            ord_res = orchestrator.confirm(uid, pv.preview_token, f"race-key-{idx}", pv.total_cents)
            with race_lock:
                successes.append(ord_res)
        except InsufficientStockError as exc:
            with race_lock:
                failures.append(exc)

    threads = [threading.Thread(target=_buyer, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(successes) == 2 and len(failures) == 3
    assert inventory.get_available("SKU-XM5-BLK-AMZ") == 0

    print(
        "All Amazon E-Commerce LLD tests passed "
        "(Buy Box & Search, Guest Cart Merge, Price Drift Detection, Promo Strategy, "
        "Saga Compensation, Idempotent Replay, and 5-Thread Zero-Oversell Checkout)."
    )


if __name__ == "__main__":
    run_tests()
