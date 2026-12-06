# Amazon E-Commerce (Catalog, Cart & Checkout) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for an **Amazon-scale E-Commerce platform (Catalog, Search, Shopping Cart, and Checkout)** from scratch—covering **HLD**, **Polyglot Storage**, **Cart Merging & Consistency**, **Two-Phase Checkout with Idempotency & Saga**, **Hot-SKU Caching**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`Browse/Search`, `Product Detail`, `Cart`, `Checkout`), Non-functional (AP for catalog/cart vs CP for checkout/inventory/payment, read-heavy `100:1` ratio, `< 100 ms` PDP, `99.99%` availability), clarify scope (`Marketplace sellers` vs `Fulfillment`). |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `50M` DAU, `500M` SKUs, read QPS (`~60k` avg, `~200k` peak), checkout QPS (`~1.2k` avg, `~10k` peak), catalog DB sizing (`~1 TB`), Redis cache sizing, search index sizing. |
| **09–13 min** | **3. API Design & Data Model** | REST/gRPC APIs with `Idempotency-Key` & `cart_version`, polyglot DB choices (Document/NoSQL for catalog, OpenSearch for search, Redis+DynamoDB for cart, Relational/ACID for checkout/orders). |
| **13–19 min** | **4. High-Level Architecture** | API Gateway, Read path (CDN + Catalog + Search + Pricing/Promo + Inventory Badge), Write path (Cart Service), Checkout Orchestrator (Inventory Reserve -> Payment -> Order). |
| **19–27 min** | **5. Deep Dive #1: Catalog, Search & Hot-SKU Scaling** | Flexible EAV/Document schema for heterogeneous products, Search index sync via CDC (Debezium + Kafka), **Request Coalescing / Multi-tier Caching** for celebrity/viral SKUs, dynamic Pricing & Eligibility overlay. |
| **27–35 min** | **6. Deep Dive #2: Shopping Cart Architecture** | Guest vs Authenticated cart, **Dynamo-style AP availability + Read-Time Merge**, **Price-drift detection** (`snapshot_price` vs `live_price`), TTL & cart abandonment cleanup. |
| **35–38 min** | **7. Deep Dive #3: Checkout, Idempotency & Saga** | Checkout Orchestrator workflow, `Idempotency-Key` state machine, **Price Lock Token**, Inventory Reservation + Payment Authorization Saga, Outbox pattern for downstream fulfillment. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `CatalogService`, `CartService` (guest merge + price validation), `CheckoutOrchestrator` (idempotent 2-phase reserve -> pay -> confirm/compensate), `PromoEngine` (Strategy/Chain). |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Price changes while item is in cart, double-click on "Place Order", partial cart stockout, seller updates product mid-checkout, cart > max item limit. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Product Catalog & Product Detail Page (PDP):** Sellers/admins publish products with heterogeneous attributes (e.g., shoes have `size/color`, laptops have `RAM/CPU/wattage`). Users browse categories and view PDP (`title`, `images`, `price`, `availability badge`, `seller offers`).
2. **Search & Faceted Filtering:** Full-text search with typo tolerance, faceted filters (`brand`, `price_range`, `rating`, `Prime-eligible`), and personalized/relevance sorting.
3. **Shopping Cart:** Add/update/remove items, persist across devices, support **guest carts** (unauthenticated browser session) and **seamless merge on login**, validate stock & price changes at checkout.
4. **Checkout & Order Placement:** Apply promo codes/tax/shipping, reserve inventory, authorize payment, create durable order, and emit events to fulfillment/notifications—**never** double-charge or oversell.

### Non-Functional Requirements (NFR)
1. **Right Consistency Per Boundary (Crucial Framing!):**
   - **Catalog & Search:** Eventual consistency (`1–5s` propagation lag) is totally fine; prioritize **High Availability & Ultra-Low Latency** (`< 100 ms` p99).
   - **Cart:** **AP (High Availability, Dynamo paper model)** — "Add to Cart" should *never* fail! Merge conflicts resolve via union/last-write-wins or max-quantity rules.
   - **Checkout / Inventory / Payment:** **CP / Strong Consistency (ACID)** — Never oversell stock or double-charge a card.
2. **Massive Read/Write Asymmetry:** ~`100:1` to `500:1` read-to-write ratio on catalog vs. checkout.
3. **Availability:** `99.99%` for Browse/Cart ("Always let the user shop"); `99.95%+` for Checkout.
4. **Peak Scalability:** Handle `5x–10x` traffic bursts (Prime Day / Black Friday) cleanly via graceful degradation (e.g., show cached stock badges, disable personalized recommendations under load).

> **Interview Tip — Ask 3 crisp clarifying questions, then lock defaults:**
> *"1) Should we support multi-seller marketplace offers per product (like Amazon Buy Box), or single-merchant catalog? 2) Do we need full-text search & recommendations, or focus mainly on Catalog, Cart, and Checkout? 3) What is our scale target—say 50M DAU and 500M SKUs?"*
> *(Lock defaults: Multi-seller Buy Box model, 50M DAU, 500M SKUs, focus on Catalog/Cart/Checkout + Search sync.)*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

Let's size an Amazon-scale storefront:

1. **Traffic & QPS:**
   - **DAU:** `50M` users/day, averaging `20` page/browse requests and `0.1` checkout/day.
   - **Browse / PDP Reads:** $50\text{M} \times 20 = 1\text{B requests/day} \approx \mathbf{12{,}000\text{ avg QPS}}$ (with browse+search+images, API calls $\approx \mathbf{60{,}000\text{ avg QPS}}$, **Peak ~200,000–300,000 QPS**).
   - **Cart Writes:** ~`5%` of browse = **~3,000 avg QPS** (**Peak ~15,000 QPS**).
   - **Checkout / Orders:** $50\text{M} \times 0.1 = 5\text{M orders/day} \approx \mathbf{60\text{ avg QPS}}$ (Wait: during Prime Day / flash spikes, peak checkout can surge to **~5,000–10,000 QPS**!).

2. **Storage Sizing (Catalog & Cart):**
   - **Catalog:** `500M` SKUs $\times$ `2 KB` structured JSON metadata = **`1 TB`** raw catalog data (easily sharded in DynamoDB/MongoDB; images `~500 KB` $\times$ `5` per SKU = `1.25 PB` in S3 + CloudFront CDN).
   - **Search Index:** `500M` docs $\times$ `1 KB` indexed fields $\approx \mathbf{500\text{ GB}}$ in RAM/NVMe across OpenSearch shards.
   - **Active Carts:** `50M` active carts $\times$ `2 KB` = **`100 GB`** $\to$ fits comfortably in a Redis Cluster (hot) backed by DynamoDB (durable with 30-day TTL).

3. **Bandwidth & Cache Hit Ratio:**
   - With `98%` CDN/Redis cache hit rate on hot catalog/PDP reads, backend Catalog DB sees only `2%` of `200k` = **`4,000 QPS`**!

---

## 3. API Design & Data Model (09–13 min)

### Core REST / gRPC APIs

```http
# 1. Catalog & Product Detail (Read-heavy, CDN/Redis cached)
GET /v1/products/{product_id}?region=US-EAST&zip=94105
  -> 200 { product_id, title, attributes, buy_box_offer: { seller_id, price_cents, stock_badge }, version }

GET /v1/search?q=wireless+headphones&brand=Sony&max_price=30000&sort=relevance&cursor=...
  -> 200 { items: [...], facets: {...}, next_cursor }

# 2. Cart Service (AP, supports Guest session or Auth user_id)
POST /v1/cart/items   (Header: X-Cart-Owner: user_123 | guest_abc)
  Body: { sku_id, seller_id, quantity, snapshot_price_cents }
  -> 200 { cart_id, items: [...], cart_version, warnings: [] }

POST /v1/cart/merge   (Called on login)
  Body: { guest_cart_id, user_id }
  -> 200 { merged_cart_id, items: [...], price_changes: [...] }

# 3. Checkout (CP, strictly idempotent!)
POST /v1/checkout/preview
  Body: { cart_id, address_id, promo_code }
  -> 200 { checkout_token, line_items, discount_cents, tax_cents, shipping_cents, total_cents, price_lock_expires_at }

POST /v1/checkout/confirm   (Header: Idempotency-Key: uuid-v4)
  Body: { checkout_token, payment_method_id, expected_total_cents }
  -> 201 { order_id, status: "CONFIRMED", payment_tx_id, estimated_delivery }
  # 409 CONFLICT if stock unavailable or price changed without user acknowledgment
```

### Polyglot Data Model (Choosing the Right DB per Service)

| Domain | Database Choice | Why This DB? | Key Schema / Partitioning |
| :--- | :--- | :--- | :--- |
| **Catalog** | **Document / NoSQL** (DynamoDB / MongoDB) | Heterogeneous product attributes (`shoes` vs `laptops`), massive scale, key-value + document reads. | `PK: product_id`, `SK: offer#seller_id`, JSON `attributes` blob. |
| **Search** | **OpenSearch / Elasticsearch** | Inverted index, BM25 relevance, fuzzy matching, multi-facet aggregations. | Sharded by `category` / `hash(product_id)`; synced asynchronously via CDC. |
| **Cart** | **Redis Cluster + DynamoDB** | Sub-10ms reads/writes + 30-day TTL persistence + AP availability. | `PK: owner_id (user#123 or guest#xyz)`, `items: Map<sku_id, CartItem>`, `version`. |
| **Orders & Checkout** | **PostgreSQL / CockroachDB / Spanner** | ACID transactions, strict relational integrity, idempotency table, outbox pattern. | `orders(order_id PK, user_id, idempotency_key UNIQUE, total_cents, status)` |

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    Client["Web / Mobile Clients"] --> CDN["CloudFront CDN<br/>(Images, Static PDP Fragments)"]
    Client --> APIGW["API Gateway<br/>(Auth, Rate Limit, Routing)"]

    subgraph ReadPath["Browse & Discovery (AP / Eventual Consistency)"]
        APIGW --> SearchSvc["Search Service"] --> OS[("OpenSearch Cluster")]
        APIGW --> PDP["PDP Aggregator Service"]
        PDP --> CatSvc["Catalog Service"] --> RedisCat[("Redis Cache")] --> CatDB[("Catalog NoSQL")]
        PDP --> PriceSvc["Pricing & Promo Service"]
        PDP --> InvBadge["Inventory Read Cache<br/>(IN_STOCK / LOW_STOCK)"]
    end

    CatDB -->|"CDC (Debezium)"| Kafka[("Kafka Event Bus")]
    Kafka -->|"Async Indexer"| OS

    subgraph CartCheckout["Cart (AP) -> Checkout (CP)"]
        APIGW --> CartSvc["Cart Service"] --> CartStore[("Redis + DynamoDB")]
        APIGW --> Checkout["Checkout Orchestrator"]
        Checkout --> InvSvc["Inventory Service (CP)"]
        Checkout --> PaySvc["Payment Gateway (Stripe/Adyen)"]
        Checkout --> OrderSvc["Order Service (ACID + Outbox)"]
    end

    OrderSvc -->|"Outbox CDC"| Kafka
    Kafka --> Fulfill["Fulfillment & Notification Workers"]
```

### Checkout Sequence Flow (Critical Path)

```mermaid
sequenceDiagram
    participant U as Client
    participant CO as Checkout Orchestrator
    participant Cart as Cart Service
    participant Inv as Inventory Service
    participant Pay as Payment Service
    participant Ord as Order DB (ACID + Outbox)

    U->>CO: POST /checkout/confirm (Idempotency-Key: K1)
    CO->>CO: Check idempotency_records[K1] -> MISS (insert IN_PROGRESS)
    CO->>Cart: Fetch & Validate Cart (live prices + promos)
    CO->>Inv: ReserveStock(reservation_id=K1, items, ttl=10m)
    Inv-->>CO: 200 RESERVED
    CO->>Pay: AuthorizePayment(idempotency_key=K1, amount=total)
    alt Payment Authorized
        Pay-->>CO: 200 AUTH_SUCCESS (tx_id)
        CO->>Ord: BEGIN TX: Create Order + Outbox Event + Save Idempotency(COMPLETED)
        Ord-->>CO: COMMIT OK
        CO->>Inv: ConfirmReservation(K1) (or async via Kafka)
        CO-->>U: 201 Order Confirmed
    else Payment Failed / Timed Out
        Pay-->>CO: 402 PAYMENT_DECLINED
        CO->>Inv: ReleaseReservation(K1) (Compensating Action!)
        CO->>Ord: Mark Idempotency(FAILED)
        CO-->>U: 402 Payment Failed (Stock Released)
    end
```

---

## 5. Deep Dive #1: Catalog, Buy Box, Search Sync & Hot-SKU Protection (19–27 min)

### 5.1 Flexible Schema for Heterogeneous Products
How do you store 500M products where a T-shirt has `{size, fabric, fit}` and an SSD has `{capacity_gb, nvme_gen, read_mbps}`?
- **Bad:** A single wide SQL table with 5,000 nullable columns, or classic EAV (`Entity-Attribute-Value`) joins that require 10 self-joins per PDP render.
- **Good (Hybrid Document + Typed Core Columns):**
  - **Core relational/indexed columns:** `product_id`, `category_id`, `brand`, `title`, `status`, `created_at`.
  - **Flexible `attributes` JSON/Document:** Validated at write time against a **Category Attribute Schema Registry** (e.g., `category=laptops` requires `ram_gb: int`, `cpu: string`).
  - **Variant Grouping (`Parent ASIN` vs `Child SKU`):** A shirt is 1 `parent_product_id` (`"P100"`) with N variant `sku_id`s (`"P100-RED-M"`, `"P100-BLK-L"`). Search indexes the *parent* (avoiding 20 duplicate search results for 20 sizes), while Cart/Inventory operate on the *child SKU*.

### 5.2 CDC Pipeline for Search Sync (Why Dual-Writes Fail)
- **Never** write to `CatalogDB` and `OpenSearch` directly in the same API request—if OpenSearch times out, the DB and Search index silently diverge!
- **Solution (CDC):** Seller writes to `CatalogDB` $\to$ **Debezium / DynamoDB Streams** captures the WAL/stream $\to$ **Kafka** (`catalog.updated`) $\to$ **Search Indexer Consumer** batches updates (`bulk_index` every 500ms) into OpenSearch.

### 5.3 Multi-Tier Caching & Hot-SKU Thundering Herd
On Prime Day, 100,000 users hit the PDP for the same discounted PS5 (`sku_id = "PS5-DISC"`) simultaneously:
1. **CDN Edge Cache:** Static PDP shell + images cached at edge (`TTL = 60s`).
2. **Distributed Redis Cluster:** Caches product metadata (`TTL = 5m` + jitter).
   - **Hot-Key Problem:** A single Redis shard holding `"PS5-DISC"` gets overwhelmed at `200k QPS`.
   - **Fix #1 (In-Process L1 Cache):** Each PDP stateless pod keeps a tiny `10s`-TTL local LRU cache (`L1`) for the top 1,000 hot SKUs $\to$ absorbs 95% of reads in RAM without even touching Redis!
   - **Fix #2 (Singleflight / Request Coalescing):** On cache miss, only **1** goroutine/thread per pod queries Redis/DB while 500 concurrent requests wait on the same future.
3. **Price & Inventory Isolation:** Never bake fast-changing `stock_count` or `flash_price` into the 5-minute cached PDP blob! Fetch `Catalog` (cached 5m), `Price` (cached 10s), and `StockBadge` (`IN_STOCK` / `ONLY_3_LEFT` / `OUT_OF_STOCK`, cached 1–2s) in parallel inside the PDP Aggregator.

---

## 6. Deep Dive #2: Shopping Cart Architecture (27–35 min)

### 6.1 Why Cart Is AP (Dynamo Paper Model)
Amazon's famous 2007 Dynamo paper was built for the shopping cart: **"A user must ALWAYS be able to add an item to their cart, even during network partitions."**
- Under a partition or multi-region replication delay, two concurrent writes to the same user's cart (`Add Item A` in Region 1, `Add Item B` in Region 2) should **merge**, not throw a `500` error!
- **Conflict Resolution Rules (Semantic Merge):**
  - Adding distinct SKUs $\to$ **Set Union** (`{A} ∪ {B} = {A, B}`).
  - Same SKU modified concurrently $\to$ **Max Timestamp (LWW)** or **Max Quantity** (`max(q1, q2)`), never silently dropping an item!
  - *Delete vs Add conflict:* Use per-item `tombstone` timestamps (`updated_at` > `deleted_at`) so a stale add doesn't resurrect a deliberately deleted item.

### 6.2 Guest Cart -> Authenticated Cart Merge
1. Unauthenticated user gets an opaque `guest_cart_id` cookie (`TTL = 7 days`).
2. User logs in $\to$ client calls `POST /v1/cart/merge`:
   - For each item in `guest_cart`: if `sku_id` not in `user_cart`, add it; if already present, take `min(MAX_QTY_PER_SKU, guest_qty + user_qty)` (or `max`, depending on product spec—state your choice clearly!).
   - Mark `guest_cart` merged/deleted so repeated login callbacks are idempotent.

### 6.3 Price Drift & Stock Stale Detection
- When a user adds an item at `\$100` (`snapshot_price_cents = 10000`), they might check out 3 days later when the price is `\$120` or `\$85`.
- **Rule:** Cart stores `snapshot_price_cents` **purely for UX comparison**. On `GET /cart` and `POST /checkout/preview`, Cart calls `PricingService` for `live_price_cents` and returns structured `price_changes` banners:
  - *"Good news! Item X dropped from \$100 to \$85."*
  - *"Price increased from \$100 to \$120 — please review before placing order."*
- **Checkout NEVER charges `snapshot_price_cents`!** It validates against a signed, short-lived **`price_lock_token`** (`TTL = 10 min`) issued during `checkout/preview`.

---

## 7. Deep Dive #3: Checkout, Idempotency & Saga Pattern (35–38 min)

1. **Idempotency at Every Hop:**
   - Client generates `Idempotency-Key` (UUID) when opening checkout confirmation.
   - `CheckoutOrchestrator` stores `(idempotency_key, request_hash, state: IN_PROGRESS | COMPLETED | FAILED, response_json)`.
   - If user double-clicks or network retries:
     - Same `request_hash` + `COMPLETED` $\to$ return cached `201 Order Confirmed` immediately!
     - Same `request_hash` + `IN_PROGRESS` $\to$ return `409 Conflict / Retry-After` (prevents concurrent double-execution!).
     - Different `request_hash` with reused key $\to$ `422 Unprocessable Entity`.
2. **Checkout Validation & Two-Phase Saga:**
   - **Step 1 (Price & Promo Lock):** Re-verify live prices & promo eligibility (`MIN_SPEND`, `MAX_USES`, `EXPIRY`).
   - **Step 2 (Reserve Inventory):** Call `InventoryService.Reserve(order_ref=idempotency_key, items, ttl=10m)` — **MUST happen BEFORE charging the user's card!** (Charging first and then discovering 0 stock leads to painful refund delays and angry customers.)
   - **Step 3 (Authorize Payment):** Call Payment Gateway with `idempotency_key`. Capture happens either immediately or upon shipment (Amazon captures on shipment; digital goods capture immediately).
   - **Step 4 (Persist Order + Outbox Atomically):** Write `Order` row + `Outbox` event (`OrderConfirmed`) in one local ACID DB transaction. If Payment failed, **compensate** by releasing the Inventory Reservation immediately.

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class Product {
        +str product_id
        +str title
        +str category
        +Dict~str, Any~ attributes
        +List~SellerOffer~ offers
        +get_buy_box_offer() Optional~SellerOffer~
    }

    class CatalogService {
        -Dict~str, Product~ _products
        -Dict~str, List~ _inverted_index
        +upsert_product(product)
        +get_pdp(product_id) ProductDetailView
        +search(query, category, max_price, sort_by) List~Product~
    }

    class CartItem {
        +str sku_id
        +str seller_id
        +int quantity
        +int snapshot_price_cents
        +int updated_at_ms
    }

    class CartService {
        -Dict~str, Cart~ _carts
        +add_item(owner_id, sku_id, seller_id, qty, price) Cart
        +update_qty(owner_id, sku_id, qty) Cart
        +merge_guest_cart(guest_id, user_id) Cart
        +validate_cart_against_live_state(owner_id, catalog, inventory) CartValidationResult
    }

    class PromoStrategy {
        <<interface>>
        +calculate_discount(subtotal_cents, items) int
    }

    class CheckoutOrchestrator {
        -CartService _cart
        -CatalogService _catalog
        -InventoryGateway _inventory
        -PaymentGateway _payment
        -Dict~str, IdempotencyRecord~ _idempotency
        +preview(owner_id, promo_code) CheckoutPreview
        +confirm(owner_id, preview_token, idempotency_key, fail_payment) Order
    }

    Product *-- SellerOffer
    CartService *-- Cart
    Cart *-- CartItem
    CheckoutOrchestrator --> CartService
    CheckoutOrchestrator --> CatalogService
    CheckoutOrchestrator --> PromoStrategy
```

### Design Patterns Used
1. **Strategy Pattern (`PromoStrategy`):** Cleanly isolates `PercentagePromo`, `FlatThresholdPromo`, and `FreeShippingPromo` without cluttering `CheckoutOrchestrator` with `if/elif` chains.
2. **Idempotent Command / State Machine (`IdempotencyRecord`):** Guards `confirm()` against concurrent double-clicks (`IN_PROGRESS`), replays (`COMPLETED`), and payload tampering (`request_hash` mismatch).
3. **Saga Orchestrator (`CheckoutOrchestrator.confirm`):** Coordinates `ReserveInventory -> AuthorizePayment -> CreateOrder`, automatically invoking `release_reservation` as a compensating action if payment fails or throws.
4. **Buy Box Ranking Policy:** `Product.get_buy_box_offer()` scores active in-stock seller offers by `(landed_price, seller_rating, prime_eligible)`.

> **Reference Implementation:** See [amazon_ecommerce_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/amazon_ecommerce_lld.py) for a complete, runnable Python implementation with Catalog + Search + Buy Box, Cart with Guest-to-User Merge & Price-Drift Detection, Promo Strategies, Idempotent Saga Checkout, and full unit + concurrency tests.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What if a user opens checkout when price is \$100, and the seller raises it to \$150 30 seconds later before they click Pay?"**
   - *A:* `checkout/preview` issues a signed `price_lock_token` valid for e.g. `10 minutes` (or enforces `expected_total_cents`). If the token is still valid, honor the locked price (seller absorbs minor drift or platform covers bounded delta); if expired, reject with `409 PRICE_CHANGED` and prompt the user to refresh preview.
2. **Q: "What if the user has 3 items in their cart, and only 2 are in stock at checkout?"**
   - *A:* Never silently ship 2 items and charge for 2 without consent! Fail checkout atomically with `409 PARTIAL_OUT_OF_STOCK` detailing exactly which `sku_id` has `available_qty < requested_qty`, so the user can adjust or "Save for Later."
3. **Q: "What if Checkout crashes AFTER `AuthorizePayment` succeeds, BEFORE `CreateOrder` commits?"**
   - *A:* That's why we pass `idempotency_key` to Payment and persist `IN_PROGRESS` state in Checkout DB! When the client retries with the same `Idempotency-Key` (or a background reconciliation job sweeps stuck `IN_PROGRESS` records > `30s`), it queries Payment status by `idempotency_key`—if authorized, it finishes creating the order; if abandoned, it voids the authorization and releases the inventory reservation.
4. **Q: "How do you prevent a malicious user from adding 100 items to cart to lock inventory?"**
   - *A:* **Cart NEVER reserves inventory!** Only `Checkout -> Place Order` creates a short-lived reservation (`10 min` TTL). Adding to cart is completely non-blocking and unreserved.
5. **Q: "How do you handle a seller changing product title/specs AFTER an order is placed?"**
   - *A:* `OrderItem` stores an immutable **snapshot** (`title`, `sku_id`, `unit_price_cents`, `seller_id`) at purchase time—never a foreign key back to mutable catalog rows!
6. **Q: "How do you bound cart size against abuse?"**
   - *A:* Enforce `MAX_DISTINCT_SKUS = 50` and `MAX_QTY_PER_SKU = 20` (or per-SKU seller limit) in `CartService`, plus a `30-day` DynamoDB/Redis TTL on inactive carts.
