# Stock Exchange (Order Matching Engine & Limit Order Book) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for an **Electronic Stock Exchange** end-to-end—covering **Ultra-Low Latency Deterministic Order Matching**, **Price-Time Priority Limit Order Book (L2/L3)**, **Symbol-Partitioned Single-Writer Ring Buffer (Disruptor)**, **Pre-Trade Risk Checks**, **WAL + Snapshot Deterministic Recovery**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Order Entry (`LIMIT`, `MARKET`, `IOC`, `FOK`, `CANCEL`, `MODIFY`), Price-Time Priority Matching, Pre-Trade Risk Checks, L2/L3 Market Data Feed, Clearing/Settlement events. **NFR:** `< 100 µs` matching latency (`p99`), deterministic replay, zero data loss (`RPO = 0`), `500K–1M+ orders/sec` burst. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Peak order rate (`500K orders/sec`, `100K/sec` on top hot symbol), memory for active Limit Order Book (`~2–4 GB` total RAM across shards), WAL disk/network throughput (`~100–150 MB/s`), L2/L3 market data fan-out bandwidth. |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | Binary Order Entry (`FIX`/`OUCH`) & Market Data (`ITCH`) contracts, integer tick/minor-unit pricing (no `float`!), Order State Machine, L3 Order Book & Execution Report schemas. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw end-to-end architecture: `Trading Gateway -> Pre-Trade Risk -> Sequencer/WAL -> Symbol-Partitioned Matching Engine -> Outbound Drop-Copy & Market Data Multicast (ITCH)`. |
| **17–24 min** | **5. Deep Dive #1: Limit Order Book & Order Types** | `O(1)` Cancel/Modify via **PriceLevel Doubly-Linked List + Order HashMap**, sorted price tree/array, exact semantics of `LIMIT`, `MARKET`, `IOC`, `FOK` (atomic pre-check), and Self-Trade Prevention (`STP`). |
| **24–31 min** | **6. Deep Dive #2: Ultra-Low Latency Concurrency (Disruptor)** | Why locks/DBs kill exchange latency; **Single-Writer Principle**, **Symbol-Partitioned LMAX Disruptor Ring Buffer**, cache-line padding, zero-allocation hot path, deterministic single-threaded execution. |
| **31–36 min** | **7. Deep Dive #3: Pre-Trade Risk, WAL & Failover** | Inline fat-finger price collars, buying power/position checks, **Deterministic WAL + Aeron/Raft Replication**, active-passive hot-standby failover (`RPO = 0`, `< 1s RTO`), market halt & auction/circuit-breaker handling. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `MatchingEngine`, `RingBufferSequencer`, `PreTradeRiskEngine`, `OrderBook`, `PriceLevel` (DLL), `WriteAheadLog`, Strategy/Command pattern for order execution + clickable `_lld.py`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Clock sync (`PTP`), hot-symbol skew (AAPL vs micro-caps), GC pauses, TCP vs UDP multicast market data, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Order Lifecycle Management:** Accept `NEW` orders (`LIMIT`, `MARKET`), `CANCEL`, and `MODIFY` (cancel/replace) with Time-in-Force (`GTC`, `IOC`, `FOK`) and **idempotent `client_order_id`** deduplication per broker session.
2. **Deterministic Price-Time Priority Matching:** Match aggressive orders against resting passive orders strictly by **Best Price first**, then **FIFO arrival sequence (`seq_num`)** at that price level.
3. **Pre-Trade Risk & Compliance:** Validate every incoming order before it enters the book: price collar (fat-finger protection), max quantity/notional, available cash/position limits, and **Self-Trade Prevention (`STP`)**.
4. **Real-Time Market Data Dissemination:** Publish deterministic **L3 (order-by-order)** and **L2 (aggregated price-level depth)** incremental updates plus **Trade Prints** (`ticker tape`) with monotonic sequence numbers.
5. **Post-Trade Execution & Clearing:** Emit immutable `ExecutionReport` events downstream to Clearing, Settlement (`T+1`), Custody, and Regulatory Audit (`CAT` / `MiFID II`).

### Non-Functional Requirements (NFR)
1. **Ultra-Low & Predictable Latency:** Core matching engine `< 10 µs` (`p99`), gateway-to-gateway wire-to-wire `< 100 µs` (`p99`). **Zero database I/O, zero mutex contention, and zero garbage collection** on the matching hot path.
2. **Strict Determinism:** Given the exact same ordered input log (`seq_num`), replaying the engine on any machine or standby replica must produce **bit-for-bit identical trades, order states, and book snapshots**.
3. **Zero Data Loss (`RPO = 0`) & High Availability (`99.999%` during market hours):** Replicated append-only Write-Ahead Log (WAL) + hot-standby matching engine per partition (`< 1 sec` failover).
4. **High Throughput:** Sustain **100K–500K+ orders/sec** steady state, absorbing **1M+ orders/sec** bursts at market open (`09:30 ET`) and close (`16:00 ET`).
5. **Exact Financial Precision:** Represent all prices in **integer ticks** (or fixed-point minor units like `1/10000` of a dollar = `1 mil`)—**never IEEE-754 `float`**.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a deterministic electronic stock exchange core covering Gateway/FIX ingress, inline pre-trade risk checks, a symbol-partitioned single-writer matching engine using an L2/L3 Limit Order Book, replicated WAL recovery, and outbound market data feeds. We'll assume ~500K peak orders/sec, sub-100 µs wire-to-wire matching, and RPO=0 durability. Does that scope match what you'd like to explore?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Throughput & Hot-Symbol Skew
- **Listed Symbols:** `10,000` equities/ETFs.
- **Daily Volume:** `~200M` incoming order messages/day (including cancels/modifies; cancel-to-trade ratio in modern electronic markets is ~20:1 to 50:1).
- **Peak Rate (Market Open/Close):** **500,000 orders/sec** exchange-wide.
- **Power-Law Skew:** Top 1% of symbols (e.g., `AAPL`, `NVDA`, `SPY`) attract **~20% of all flow** $\rightarrow$ **100,000 orders/sec on a single hot symbol**!
  - Budget per order on a single core: $\frac{1\text{ sec}}{100{,}000} = 10\text{ }\mu\text{s}$ max average; targeting **1–3 µs** gives 3x–10x headroom.

### Memory Sizing (100% In-Memory Order Book)
- **Active Resting Orders at Peak:** Assume `10M` open orders across all `10,000` symbols (~1,000 open orders avg/symbol, up to 100K on `SPY`).
- **Per Order Struct (cache-aligned):** `~128 bytes` (`order_id`, `account_id`, `symbol_id`, `price_ticks`, `qty`, `filled_qty`, `side`, `seq_num`, prev/next pointers).
  - Active orders RAM: $10\text{M} \times 128\text{ B} = \mathbf{1.28\text{ GB}}$.
- **HashMap Index + PriceLevel Nodes:** `~2x` overhead $\rightarrow$ **~2.5–3 GB total RAM** across all matching shards! Easily fits in L3 cache + RAM on a handful of bare-metal servers.

### WAL & Market Data Bandwidth
- **Order Message Size (Compact Binary):** `64 bytes/msg`.
  - Peak WAL write throughput: $500{,}000 \times 64\text{ B} = \mathbf{32\text{ MB/s}}$ (plus metadata/headers $\approx$ **50 MB/s**)—easily handled by NVMe SSD + RDMA/10GbE replication!
- **Outbound Market Data (ITCH):** Suppose each order generates ~1.5 outbound market data deltas (`48 B` each):
  - $500{,}000 \times 1.5 \times 48\text{ B} = \mathbf{36\text{ MB/s}}$ ($\approx$ **300 Mbps**)—delivered via **UDP Multicast** inside the colocation fabric so adding 500 institutional subscribers does not multiply sender CPU!

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

Exchanges separate the **Order Entry Protocol** (private TCP, e.g., **FIX** for retail/brokers or binary **OUCH** for HFTs) from the **Market Data Protocol** (public UDP Multicast, e.g., **ITCH**).

### Binary / API Order Contracts
```json
// Submit Order (Order Gateway -> Matching Partition)
{
  "client_order_id": "brk77-ord-99281",
  "account_id": "acct_4012",
  "symbol": "AAPL",
  "side": "BUY",                  // BUY | SELL
  "order_type": "LIMIT",          // LIMIT | MARKET
  "time_in_force": "GTC",         // GTC | IOC | FOK
  "price_ticks": 1852500,         // $185.2500 in 1e-4 tick units (integer!)
  "quantity": 500,
  "stp_mode": "CANCEL_NEWEST"     // NONE | CANCEL_NEWEST | CANCEL_OLDEST | CANCEL_BOTH
}
```

```json
// Outbound ExecutionReport (Deterministic Output Event)
{
  "exec_id": "exec-000184920",
  "seq_num": 184920,
  "order_id": "exch-900012",
  "client_order_id": "brk77-ord-99281",
  "status": "PARTIALLY_FILLED",   // NEW | PARTIALLY_FILLED | FILLED | CANCELED | REJECTED
  "last_px_ticks": 1852400,
  "last_qty": 200,
  "leaves_qty": 300,
  "match_timestamp_ns": 1733410000123456789
}
```

### Order State Machine
```mermaid
stateDiagram-v2
    [*] --> PENDING_RISK : "Ingress"
    PENDING_RISK --> REJECTED : "Risk Check Failed / FOK Unfillable"
    PENDING_RISK --> NEW : "Rest on Book (GTC)"
    PENDING_RISK --> PARTIALLY_FILLED : "Partial Match + Rest"
    PENDING_RISK --> FILLED : "Fully Matched"
    NEW --> PARTIALLY_FILLED : "Passive/Aggressive Partial Fill"
    NEW --> FILLED : "Full Fill"
    NEW --> CANCELED : "Cancel / IOC Remainder / STP"
    PARTIALLY_FILLED --> FILLED : "Remaining Qty Filled"
    PARTIALLY_FILLED --> CANCELED : "Cancel Remainder / IOC"
```

### Why Integer Ticks & Fixed-Point Arithmetic?
- Never store prices as `float` (`0.1 + 0.2 = 0.30000000000000004` breaks exact price-level hash lookups and causes penny-rounding drift across millions of trades).
- Store `price_ticks: int` (e.g., `1 tick = $0.0001` or `1 cent`) and compute notional as `price_ticks * qty` in `int64` / `int128`.

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Brokers["Brokers / Market Makers\n(FIX / Binary OUCH over TCP)"] --> GW["Order Entry Gateways\n(Auth, Throttle, Protocol Decode)"]
    GW --> Risk["Pre-Trade Risk Gate\n(Collar, Max Qty, Buying Power)"]

    subgraph Partition ["Symbol Partition Shard (e.g., AAPL..AMZN)"]
        Risk -->|"Publish Command"| Seq["Sequencer & Replicated WAL\n(Ring Buffer + Raft / Aeron Sync)"]
        Seq -->|"Replicate Sync"| Standby["Hot Standby Replica\n(Shadow Book in RAM)"]
        Seq -->|"Single-Writer Poll"| ME["Deterministic Matching Engine\n(1 Pinned Core, Zero Locks, L2/L3 Book)"]
    end

    ME -->|"Trade & Book Deltas"| MData["Market Data Publisher\n(ITCH UDP Multicast + Gap Replay)"]
    ME -->|"Execution Reports"| DropCopy["Outbound Order Router\n(Ack/Fill Back to Brokers)"]
    ME -->|"Async Event Log"| Clearing["Clearing, Settlement & Audit\n(Kafka -> T+1 Ledger / Surveillance)"]

    MData --> Subscribers["Institutional Feeds & Retail Quote Systems"]
```

### End-to-End Request Lifecycle
1. **Order Gateway (Edge):** Broker sends FIX/OUCH message over persistent TCP/TLS. Gateway authenticates session, checks per-session message throttle, normalizes to compact binary struct, and forwards to the target **Symbol Partition** (`hash(symbol) % num_partitions` or explicit hot-symbol pinning).
2. **Pre-Trade Risk Check:** Inline check validates tick-size alignment, price collar (`±10%` of reference price), max order notional, and account buying power/short-locate balance, placing a temporary **balance/position reservation**.
3. **Sequencer & WAL Replication:** Command enters the partition's **bounded Ring Buffer** and is assigned a strictly monotonic `seq_num`, written to the **append-only WAL** and replicated synchronously to the **Hot Standby**.
4. **Deterministic Matching Core:** A **single pinned CPU thread** consumes the sequenced command from the ring buffer, executes matching against the **in-memory L3 Order Book**, updates balances, and emits deterministic `ExecutionReport` and `MarketDataDelta` events into outbound ring buffers.
5. **Outbound Fan-Out:** Market Data Publisher multicasts L2/L3 deltas (`ITCH`) with `seq_num`; Order Gateway returns `ExecutionReport` (`Ack`/`Fill`) to the originating broker; Clearing consumes the async journal for `T+1` settlement.

---

## 5. Deep Dive #1: Limit Order Book & Order Types (17–24 min)

### 5.1 Data Structures for `O(1)` Cancel and Fast Best-Price Match
In electronic exchanges, **~90–95% of all messages are `CANCEL` or `MODIFY`**, not fills! Therefore, `CANCEL` *must* be `$O(1)$`, not `$O(N)$` scanning a queue.

```mermaid
flowchart LR
    Book["OrderBook (AAPL)"] --> Bids["Bids (Max-Price First)"]
    Book --> Asks["Asks (Min-Price First)"]
    Book --> Index["Order Index HashMap\norder_id -> OrderNode*"]

    Asks --> P1["PriceLevel: 18525\n(total_qty=800, head, tail)"]
    P1 --> O1["Order #101\nqty=300"] <--> O2["Order #104\nqty=500"]
    Index -.->|"O(1) lookup & unlink"| O2
```

- **Per-Price Level (`PriceLevel`):** A **Doubly-Linked List (DLL)** of resting `OrderNode`s + cached `total_qty` and `order_count`.
  - Append new resting order: **$O(1)$** (tail insert).
  - Match head (oldest FIFO order): **$O(1)$** (head peek/pop).
  - Cancel arbitrary order: **$O(1)$** (`order_index[order_id]` $\rightarrow$ unlink node from its `PriceLevel` DLL, decrement `total_qty`; if level becomes empty, remove price from book).
- **Price Levels Container (`Bids` / `Asks`):**
  - Sorted structure (e.g., B-tree / skip list / red-black tree / indexed flat array around reference price) giving **$O(1)$ Best Bid / Best Ask** lookup via cached `best_bid` / `best_ask` pointers, and **$O(\log P)$** insert/delete of distinct price levels ($P$ = active price levels, typically `50–500`).

### 5.2 Exact Semantics of Order Types & Time-in-Force (TIF)
| Order Type / TIF | Matching Behavior | Remainder Handling | Edge Case Watch-Out |
| :--- | :--- | :--- | :--- |
| **`LIMIT` + `GTC`** | Matches opposite side up to `limit_price` | Rests remaining qty on book at `limit_price` | Self-Trade Prevention (`STP`) check before filling |
| **`MARKET`** | Sweeps opposite book regardless of price | Never rests; unfilled remainder is **canceled** | **Market Order Collar:** cap sweep at e.g. `±5%` of NBBO/reference so a thin book doesn't fill at `$999,999`! |
| **`IOC` (Immediate-or-Cancel)** | Matches immediately up to `limit_price` | Unfilled remainder is **immediately canceled** (never rests) | Partial fill is allowed |
| **`FOK` (Fill-or-Kill)** | Must fill **100% of `quantity`** immediately up to `limit_price` | If full fill impossible, **reject entire order** | **MUST perform read-only liquidity pre-scan BEFORE mutating any resting orders!** |
| **`MODIFY` (Cancel/Replace)** | Updates price or qty of resting order | Qty **decrease** keeps FIFO time priority; price change or qty **increase** loses priority (cancel + re-insert at tail!) | Atomic inside single-writer loop |

### 5.3 Self-Trade Prevention (STP)
Regulators prohibit wash trading (an institution trading with itself). Each order carries a `trader_group_id` / `account_id` and `stp_mode`:
- **`CANCEL_NEWEST`:** If incoming order would match a resting order from the same `account_id`, cancel the incoming order's remaining qty.
- **`CANCEL_OLDEST`:** Evict the resting order from the book and continue matching the incoming order against the next order in FIFO.
- **`CANCEL_BOTH`:** Cancel both orders and halt matching for that pair.

---

## 6. Deep Dive #2: Ultra-Low Latency Concurrency (Single-Writer Disruptor) (24–31 min)

### Why Traditional Multi-Threaded Locking Fails
If 16 worker threads share an `OrderBook` protected by a `Mutex` or `RWLock`:
- Lock acquisition + cache-line bouncing across CPU cores adds **5–50 µs** per op.
- Thread preemption by the OS scheduler causes **millisecond tail-latency spikes**.
- Concurrent locks make replay order **non-deterministic** unless serialized anyway.

### The Exchange Solution: Symbol-Partitioned Single-Writer LMAX Disruptor
1. **Partitioning by Symbol:** Each matching engine worker thread owns a disjoint subset of symbols (e.g., Partition 0: `AAPL` alone; Partition 1: `MSFT, GOOG`; Partition 2..N: hashed buckets). Because `AAPL` orders never interact with `MSFT` orders, **zero cross-partition coordination is needed** during matching!
2. **Pre-Allocated Ring Buffer:** Gateways (producers) and the Matching Worker (single consumer) communicate via a **power-of-2 circular ring buffer** (`2^20 = 1,048,576` slots) of pre-allocated event structs.
   - **Zero heap allocation / zero GC** during market hours.
   - **Cache-line padding** (`64 bytes`) around producer/consumer sequence cursors prevents **false sharing** between CPU cores.
   - **Busy-spin wait strategy** on a **CPU-pinned (`isolcpus`) core** eliminates OS context-switch wakeups (`< 100 ns` handoff!).
3. **Batching Effect:** Under burst load, the consumer drains all available sequenced slots `[cursor+1 .. producer_cursor]` in one memory-barrier read—amortizing synchronization cost to near zero!

```mermaid
sequenceDiagram
    autonumber
    participant GW1 as Gateway Thread 1
    participant GW2 as Gateway Thread 2
    participant RB as RingBuffer (Disruptor) + WAL
    participant ME as Single-Writer Matching Core

    GW1->>RB: Claim slot seq=101 (CAS cursor)
    GW2->>RB: Claim slot seq=102 (CAS cursor)
    GW1->>RB: Write Order A + Publish seq=101
    GW2->>RB: Write Order B + Publish seq=102
    Note over RB,ME: Consumer busy-spins on published cursor (no locks!)
    ME->>RB: Poll batch [101, 102]
    ME->>ME: Persist WAL + Match Order A -> Match Order B (FIFO!)
    ME-->>GW1: Emit ExecutionReport (seq=101)
```

---

## 7. Deep Dive #3: Pre-Trade Risk, WAL & Failover (31–36 min)

### 7.1 Inline Pre-Trade Risk Checks
Even a 1-millisecond bug in a hedge fund's algo can bankrupt a clearing firm (e.g., Knight Capital). Risk checks run **synchronously before matching**:
1. **Static Validation:** Valid symbol, active trading state (not `HALTED`), quantity $> 0$, price aligned to `tick_size`.
2. **Fat-Finger Price Collar:** Limit price must be within `±X%` (e.g., `±10%`) of the last trade / reference price; otherwise reject immediately.
3. **Max Order Size / Notional Cap:** Reject orders exceeding per-account single-order risk limits.
4. **Buying Power & Position Reservation:**
   - `BUY`: Reserve `price_ticks * qty` (or market collar notional) from `available_cash`. On fill at a better price, refund the price improvement! On cancel, release remaining reserved cash.
   - `SELL`: Reserve `qty` from `available_shares` (or short-sell locate pool).

### 7.2 Deterministic WAL, Snapshotting & Hot-Standby Failover
- **Why WAL + Memory instead of RDBMS?** Postgres takes `2–5 ms` per ACID commit. An exchange writes sequenced binary commands to a **memory-mapped / `io_uring` WAL** and replicates via **Raft / Aeron Cluster** over low-latency RDMA/10GbE (`~15–30 µs` RTT inside AZ).
- **Periodic Async Snapshots:** Every `1M` sequences (or 60s), a fork/copy or shadow replica checkpoints the full `OrderBook` state to disk/object store so startup recovery replays only the tail WAL since the last snapshot (`< 2 sec` recovery).
- **Hot Standby:** A passive replica subscribes to the exact same sequenced input stream and maintains a live shadow `OrderBook` in RAM. If Primary dies (missed heartbeats / Raft lease expiry), Standby promotes in **< 500 ms** with **zero lost orders (`RPO = 0`)**.

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class MatchingEngine {
        -PreTradeRiskEngine riskEngine
        -RingBufferSequencer sequencer
        -WriteAheadLog wal
        -Map~String, OrderBook~ books
        -Set~String~ seenClientOrderIds
        +submitOrder(OrderRequest) ExecutionResult
        +cancelOrder(CancelRequest) ExecutionResult
        +recoverFromWal() void
    }
    class RingBufferSequencer {
        -int capacity
        -SequencedCommand[] buffer
        -int writeCursor
        -int readCursor
        +publish(Command) int
        +pollBatch(int maxBatch) List~SequencedCommand~
    }
    class PreTradeRiskEngine {
        -Map~String, AccountRiskState~ accounts
        -Map~String, int~ referencePrices
        +validateAndReserve(OrderRequest) void
        +releaseReservation(Order, int qty) void
        +settleFill(Order, int fillQty, int fillPrice) void
    }
    class OrderBook {
        -String symbol
        -SortedMap~int, PriceLevel~ bids
        -SortedMap~int, PriceLevel~ asks
        -Map~String, OrderNode~ orderIndex
        +processOrder(Order) List~Trade~
        +cancel(String orderId) Order
        +modify(String orderId, int newPrice, int newQty) ExecutionResult
        +getL2Depth(int levels) L2Snapshot
    }
    class PriceLevel {
        +int priceTicks
        +int totalQty
        -OrderNode head
        -OrderNode tail
        +append(OrderNode) void
        +remove(OrderNode) void
        +peekHead() OrderNode
    }
    class WriteAheadLog {
        +append(SequencedCommand) void
        +readAll() List~SequencedCommand~
        +verifyChecksums() bool
    }

    MatchingEngine --> PreTradeRiskEngine
    MatchingEngine --> RingBufferSequencer
    MatchingEngine --> WriteAheadLog
    MatchingEngine --> OrderBook
    OrderBook --> PriceLevel : contains
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Single-Writer + Bounded Ring Buffer (`RingBufferSequencer`):** Separates concurrent order producers from the deterministic single-threaded matching loop—zero lock contention inside the `OrderBook`.
2. **Intrusive Doubly-Linked List + Hash Index (`PriceLevel` + `orderIndex`):** Delivers true **$O(1)$** cancel/remove and FIFO head matching without array shifting or heap rebuilds.
3. **Atomic Pre-Scan for `FOK`:** Checks available liquidity across opposite `PriceLevel`s *before* mutating any resting order, guaranteeing clean all-or-nothing semantics without rollback bugs.
4. **Command Sourcing + CRC32 WAL (`WriteAheadLog`):** Every state mutation flows through sequenced commands; crash recovery replays the log into a fresh engine to reproduce exact trades and L2 book snapshots.
5. **Exact Integer Arithmetic:** All prices (`price_ticks`), fills, and risk reservations use Python `int` minor units—eliminating floating-point precision drift.

*(See runnable reference implementation in [stock_exchange_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/stock_exchange_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Clock Synchronization:** Use **PTP (Precision Time Protocol / IEEE 1588)** hardware timestamping on NICs (`< 1 µs` skew) for regulatory audit trails; never rely on NTP wall clocks for ordering—ordering comes strictly from the **Sequencer `seq_num`**.
- **Market Halts & LULD (Limit Up-Limit Down):** Support per-symbol `TRADING_STATE` (`CONTINUOUS`, `HALTED`, `AUCTION`) inside the `OrderBook`. If price spikes > threshold in 5 minutes, transition to `HALTED` and clear via an opening/closing **Call Auction** (maximizing matched volume).
- **Market Data Gap Recovery:** UDP Multicast can drop packets. Run a TCP **Rewind / Snapshot + Incremental Recovery** server so subscribers experiencing sequence gaps (`msg.seq != expected`) catch up without stalling the multicast feed.

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why single-threaded matching per symbol instead of multi-threaded?**
   - Price-time matching is inherently sequential on shared state (the top of the book). Eliminating locks, context switches, and cache invalidations lets 1 pinned core match **100K–500K+ orders/sec** deterministically in `< 5 µs`.
2. **How do you scale if one symbol (`SPY`) exceeds one core's capacity?**
   - Optimize the single core first (kernel bypass like **DPDK/Solarflare OpenOnload**, zero-copy binary parsing, C++/Rust flat arrays, L1/L2 cache pinning). You cannot shard *within* a single symbol's continuous order book without violating strict price-time FIFO!
3. **How do you handle a `MARKET` order hitting an empty or ultra-thin book?**
   - Enforce a **Market Order Collar** (e.g., convert `MARKET` internally to an `IOC` limit order at `reference_price ± 5%`). Any unfilled remainder cancels rather than executing at absurd stub-quote prices (`$0.01` or `$100,000`).
4. **When does `MODIFY` (cancel/replace) keep vs. lose FIFO time priority?**
   - **Decreasing quantity only** (at the same price) **preserves** FIFO queue position. **Changing price** or **increasing quantity** (unless split into two orders) **loses** priority and moves the order to the tail of its price level.
5. **How do you prevent duplicate order submission when a broker retries after a network blip?**
   - Require a unique `(session_id, client_order_id)` per order; maintain a fast in-memory hash table of active/recent IDs (pruned end-of-day) to return the prior `ExecutionReport` idempotently.
6. **How do you protect against GC pauses if writing in Java/Go?**
   - Pre-allocate object pools (flyweight pattern in RingBuffer, primitive arrays instead of boxed objects like Agrona/LMAX) or write the core engine in **C++ / Rust** with arena allocators.
7. **Why UDP Multicast for Market Data instead of TCP per subscriber?**
   - TCP head-of-line blocking and per-connection retransmission buffers cause slow subscribers to lag or create unfair latency skew ("unfairness"). UDP Multicast delivers the packet simultaneously to all colocated subscribers in constant sender time.
8. **How do you reconcile the Exchange Ledger with Clearing (`T+1`)?**
   - Every `Trade` carries a monotonic `(partition_id, exec_seq)`. Clearing consumes the immutable sequence stream, verifying zero gaps and matching total buyer debits == seller credits + exchange fees.
9. **What happens if the Sequencer/WAL primary crashes mid-day?**
   - Replicated Raft/Aeron followers already hold every committed command up to `commit_index`. The hot standby promotes in `< 1s`, broadcasts a `SeqReset`/new-leader epoch heartbeat, and brokers reconnect to replay unacknowledged orders via `client_order_id` idempotency.
10. **How do you support Iceberg (Hidden Reserve) orders?**
    - Store `visible_qty` and `hidden_qty` on the `OrderNode`. Only `visible_qty` appears on L2/L3 market data; when `visible_qty` hits 0, replenish `min(peak_size, hidden_qty)` and **re-append to the tail** of the `PriceLevel` (standard exchange rule: hidden reloads lose time priority to visible orders!).

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our Stock Exchange achieves **sub-100 µs deterministic matching** and **zero data loss** by partitioning symbols across **single-writer matching cores** fed by an **LMAX Disruptor-style ring buffer** and **replicated WAL**. Incoming orders pass synchronous **pre-trade risk checks** (price collar, size caps, and buying-power/position reservation), receive a monotonic `seq_num`, and match inside a lock-free in-memory **Limit Order Book** built on sorted price levels + doubly-linked lists for **`O(1)` cancels** and strict **price-time FIFO**. All prices use **integer ticks**, `FOK` orders atomically pre-scan liquidity, and outbound **ExecutionReports** and **ITCH market data deltas** stream asynchronously to brokers, subscribers, and `T+1` clearing."*
