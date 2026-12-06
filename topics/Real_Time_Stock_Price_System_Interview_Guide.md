# Real-Time Stock Price System (Market Data Fan-Out & WebSockets) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Real-Time Stock Price System** (like Robinhood / TradingView / Yahoo Finance live quotes & charts) end-to-end—covering **Tick Ingestion & Normalization**, **Multi-Timeframe OHLCV + VWAP Candle Aggregation**, **Pub/Sub Fan-Out & WebSocket Gateway Sharding**, **Symbol Subscription Registry**, **Slow-Client Conflation & Backpressure**, **Snapshot + Delta Sequence Recovery**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Live L1 quotes & trades (`AAPL`, `NVDA`), Multi-timeframe OHLCV candles (`1s`, `1m`, `1h`, `1d`), Dynamic `subscribe`/`unsubscribe`, Historical chart API. **NFR:** `< 100–200 ms` glass-to-glass latency, `10M` concurrent WebSocket connections, `1M–5M ticks/sec` peak ingress, zero OOM from slow clients, zero missed/corrupted ticks. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | Ingress tick rate (`1M ticks/sec` market open), Outbound fan-out math (`10M` users $\times$ `20` symbols, why naive broadcast explodes to `200M msg/s` vs **10x–50x reduction via conflation**), WebSocket fleet sizing (`~100–200` nodes), Time-series DB sizing. |
| **09–13 min** | **3. Core Contracts, APIs & Data Model** | WebSocket Control (`SUBSCRIBE`/`UNSUBSCRIBE`) & Data Frames (`QUOTE`, `TRADE`, `CANDLE`), REST Snapshot Recovery API, integer `price_ticks` (no `float`!), OHLCV + sequence schema. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw end-to-end architecture: `Exchange Feeds -> Feed Normalizer -> Symbol-Partitioned Pub/Sub -> Candle Aggregator + Snapshot Store -> Sharded WebSocket Gateways -> Clients`. |
| **17–24 min** | **5. Deep Dive #1: Tick Normalization & OHLCV Aggregation** | Heterogeneous feed normalization (NASDAQ/NYSE/SIP), dedup & stale tick filtering, Tumbling-window **OHLCV + VWAP** state machine (`1s -> 1m -> 1h`), late-tick correction events, hot/warm/cold storage (Redis + TimescaleDB/ClickHouse). |
| **24–31 min** | **6. Deep Dive #2: WebSocket Sharding, Pub/Sub & Slow-Client Conflation** | Connection-sharded vs Symbol-sharded gateways, **Upstream Subscription Ref-Counting** (gateways subscribe only to symbols watched by their clients!), **Per-Client Conflation Map** (last-value-wins) + bounded queue eviction. |
| **31–36 min** | **7. Deep Dive #3: Snapshot + Delta Sequence Recovery & Backpressure** | Per-symbol monotonic `seq_num` gap detection, **Buffer-Deltas $\rightarrow$ Fetch Snapshot $\rightarrow$ Replay `seq > snapshot_seq`** protocol, client reconnect jitter, market-open thundering herd mitigation. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `FeedNormalizer`, `CandleAggregator`, `SymbolPubSubBroker`, `SubscriptionRegistry`, `ConflatingClientQueue`, `WebSocketGatewayShard`, `SnapshotRecoveryService` + clickable `_lld.py`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Market open/close spikes, extended-hours vs regular session candles, symbol halts, stock splits, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Multi-Exchange Tick Ingestion & Normalization:** Ingest raw L1 quotes (`bid`, `ask`, sizes) and trade prints from heterogeneous exchange feeds (NASDAQ ITCH, NYSE Pillar, Consolidated SIP, Crypto/FX) and normalize them into a canonical tick format with integer prices.
2. **Real-Time OHLCV Candle Streaming:** Aggregate normalized trades into streaming `1s`, `1m`, `5m`, `1h`, and `1d` OHLCV + VWAP candlesticks, emitting live in-progress candle updates and finalized bar closes.
3. **Dynamic Pub/Sub Subscriptions:** Clients connect over WebSocket and dynamically `SUBSCRIBE` / `UNSUBSCRIBE` to up to `N` symbols (e.g., watchlist of 50 symbols), receiving only updates for their active subscriptions.
4. **Slow-Client Conflation & Gap Recovery:** Protect gateway memory from slow mobile connections via quote conflation, and guarantee gap-free state synchronization on reconnect or packet drop via **Snapshot + Delta Sequence Recovery**.
5. **Historical Market Data Query:** Serve recent ticks and historical OHLCV bars via REST for initial chart rendering.

### Non-Functional Requirements (NFR)
1. **Low End-to-End Latency (`< 100–200 ms`):** From exchange tick arrival to mobile/browser WebSocket render (`< 50 ms` server-side pipeline).
2. **Massive Fan-Out Scale:** Support **5M–10M concurrent WebSocket connections**, **500K–1M+ raw ticks/sec** ingress at market open (`09:30 ET`), and **tens of millions of outbound frames/sec**.
3. **Resilient Backpressure (Zero OOM):** A single stalled client on a 2G/3G tunnel must **never** stall the WebSocket event loop or exhaust gateway RAM.
4. **Sequence Consistency:** Every symbol stream carries a strictly monotonic `seq_num` so clients deterministically detect gaps and recover cleanly.
5. **Exact Financial Precision:** Represent all prices in **integer minor units (`price_ticks` / cents / 1e-4)**—never IEEE-754 `float`.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a real-time stock quote & candlestick streaming platform handling ~1M peak ingress ticks/sec and ~10M concurrent WebSocket users. I'll cover feed normalization, OHLCV aggregation, symbol-partitioned pub/sub fan-out, WebSocket gateway sharding with slow-client conflation, and snapshot+delta sequence recovery. Does that scope work for you?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Ingress Tick Rate
- **Market Coverage:** `10,000` US equities + ETFs + options/crypto.
- **Peak Ingress (09:30 ET Market Open):** **1,000,000 ticks/sec** (quotes + trades combined; top 100 symbols like `SPY`, `AAPL`, `NVDA` generate ~50% of all ticks $\rightarrow$ up to **5,000–10,000 ticks/sec** on a single hot symbol!).
- **Normalized Tick Size:** `64 bytes` $\rightarrow$ Ingress bandwidth = $1\text{M} \times 64\text{ B/s} = \mathbf{64\text{ MB/s}}$.

### Outbound WebSocket Fan-Out & The Conflation Win
- **Concurrent Connected Users:** **10,000,000** open WebSockets, each watching an average of **10 symbols** (`100M` active symbol subscriptions).
- **Without Conflation (Naive Raw Tick Push):**
  - If an active symbol ticks `200 times/sec` on average across `100M` subscriptions: $\sim \mathbf{200\text{M}\text{–}500\text{M messages/sec}}$ outbound $\rightarrow$ melts mobile batteries, saturates NICs (`> 200 Gbps`), and crashes clients!
- **With Server-Side Quote Conflation (100 ms–250 ms human UI cadence or per-client backpressure):**
  - Capping quote push frequency per symbol per client to e.g. **4–10 updates/sec** (or conflating whenever the socket buffer is non-empty) slashes outbound frames by **20x–50x** $\rightarrow$ **~10M–20M frames/sec** (`~100 bytes/frame` $\approx$ **1–2 GB/s** = **8–16 Gbps** total across the global edge!).

### WebSocket Gateway Fleet Sizing
- One tuned epoll/kqueue gateway instance (Go/Rust/Netty, 16 vCPU, 32 GB RAM) comfortably holds **50,000–100,000 idle/active WebSocket connections** (TCP socket + TLS state $\approx$ 30–50 KB/conn $\rightarrow$ `~4 GB` RAM).
- For **10M concurrent connections**: $\frac{10\text{M}}{75{,}000} \approx \mathbf{135\text{–}150\text{ WebSocket Gateway nodes}}$ behind L4 Load Balancers.

### Time-Series Candle Storage (OHLCV)
- `10,000` symbols $\times$ `23,400` 1-second bars/trading-day (6.5 hours) = `234M` 1s bars/day $\times$ `64 B` $\approx$ **15 GB/day** raw ($\approx$ **3 GB/day** Gorilla/ZSTD compressed in ClickHouse/TimescaleDB).

---

## 3. Core Contracts, APIs & Data Model (09–13 min)

### WebSocket Client-Gateway Protocol
```json
// Client -> Gateway: Subscribe / Unsubscribe
{
  "op": "SUBSCRIBE",
  "symbols": ["AAPL", "NVDA"],
  "channels": ["QUOTE", "CANDLE_1M"]
}

// Gateway -> Client: Normalized Quote Update (with per-symbol monotonic seq_num!)
{
  "type": "QUOTE",
  "symbol": "AAPL",
  "seq_num": 9841205,
  "bid_ticks": 1852400,         // $185.2400 (integer 1e-4 ticks)
  "ask_ticks": 1852500,
  "last_ticks": 1852450,
  "last_size": 100,
  "exchange_ts_ms": 1733410000120,
  "conflated_count": 4          // Optional: 4 intermediate quotes collapsed for slow client
}

// Gateway -> Client: Streaming OHLCV Candle
{
  "type": "CANDLE",
  "symbol": "AAPL",
  "interval": "1m",
  "bucket_start_ms": 1733409960000,
  "open_ticks": 1851000,
  "high_ticks": 1853000,
  "low_ticks": 1850500,
  "close_ticks": 1852450,
  "volume": 48200,
  "vwap_ticks": 1851920,
  "is_closed": false,
  "seq_num": 9841205
}
```

### Snapshot Recovery API (`GET /v1/market/snapshot?symbol=AAPL`)
Returns the latest consistent L1 Quote + open OHLCV bars anchored at an exact `snapshot_seq` (`9841200`), allowing clients experiencing a sequence gap to reconcile seamlessly with buffered live deltas (`seq_num > 9841200`).

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Exch["Exchange Feeds\n(NASDAQ ITCH / NYSE / SIP)"] --> Norm["Feed Normalizers\n(Multi-Feed Dedup, Integer Ticks, Seq)"]
    Norm -->|"Symbol-Partitioned Stream"| Bus["Pub/Sub Event Backbone\n(Kafka / Aeron / NATS JetStream)"]

    Bus --> Agg["OHLCV Candle Aggregators\n(Stateful 1s/1m/1h Windows)"]
    Agg --> TSDB[("Time-Series DB\nTimescaleDB / ClickHouse")]
    Agg -->|"Candle Updates"| Bus

    Bus --> SnapCache[("Latest State & Delta Cache\nRedis / In-Memory Ring")]
    SnapAPI["Snapshot REST Service"] --> SnapCache

    Bus -->|"Filtered Symbol Fan-Out"| Dist["Market Data Distributors\n(Regional Routing Tier)"]

    subgraph WS_Fleet ["Sharded WebSocket Gateway Fleet (150+ Nodes)"]
        Dist --> GW1["WS Gateway Shard 1\n(Sub Registry + Conflation)"]
        Dist --> GW2["WS Gateway Shard N\n(Sub Registry + Conflation)"]
    end

    GW1 -->|"Conflated Push"| C1(["Retail Mobile / Web Clients"])
    GW2 -->|"Conflated Push"| C2(["Pro Trading Terminals"])
    C1 -.->|"Seq Gap -> GET /snapshot"| SnapAPI
```

### End-to-End Data Lifecycle
1. **Ingest & Normalize:** Direct exchange feed handlers decode binary UDP multicast (`ITCH`/`Pillar`), convert prices to canonical integer `price_ticks`, filter stale/duplicate packets, and assign a **per-symbol monotonic `seq_num`**.
2. **Symbol-Partitioned Pub/Sub:** Ticks publish to symbol-hashed partitions (`hash(symbol) % P`) so all ticks for `AAPL` remain strictly ordered without global coordination.
3. **Parallel Consumers:**
   - **OHLCV Candle Aggregator:** Maintains in-memory tumbling buckets (`1s`, `1m`, `5m`, `1h`), updates `O/H/L/C/V/VWAP` on each `TRADE` tick, emits candle deltas, and flushes closed bars to TimescaleDB/ClickHouse.
   - **Snapshot & Delta Ring Cache:** Retains the latest L1 state + last `K` deltas per symbol for instant gap recovery.
   - **Market Data Distributors $\rightarrow$ WebSocket Gateways:** Gateways dynamically subscribe *only* to symbols currently watched by at least one connected client (**ref-counted upstream subscription**), then fan out locally via an in-memory `SubscriptionRegistry` into per-client **conflating queues**.

---

## 5. Deep Dive #1: Tick Normalization & OHLCV Aggregation (17–24 min)

### 5.1 Heterogeneous Feed Normalization
- **Different Units & Schemas:** NASDAQ sends `price4` (`1e-4`), crypto feeds send decimal strings (`"185.24"`), and legacy feeds send `1/100` cents. The `FeedNormalizer` parses into exact **`int` ticks** (`Decimal` or string-split integer math—never `float`!) before entering the pipeline.
- **Feed Arbitration (A/B Redundant Lines):** Exchanges provide redundant `Line A` and `Line B` multicast feeds. Normalizers track `last_exchange_seq` per `(exchange, symbol)` and emit whichever line arrives first while dropping the slower duplicate—cutting tail latency!
- **Quote vs. Trade Ticks:** Top-of-book `QUOTE` ticks update `bid`/`ask` without changing `volume` or OHLCV candles; `TRADE` ticks update `last_price`, `volume`, `VWAP`, and OHLCV bars.

### 5.2 OHLCV + VWAP State Machine & Late-Tick Corrections
- **Bucket Key:** `(symbol, interval_sec, bucket_start_ms)` where `bucket_start_ms = (ts_ms // interval_ms) * interval_ms`.
- **On Trade `(price_ticks, size, ts_ms)`:**
  - If `bucket_start_ms == current_bucket`: update `high = max(high, px)`, `low = min(low, px)`, `close = px`, `volume += size`, `notional_sum += px * size`, `vwap = notional_sum // volume`.
  - If `bucket_start_ms > current_bucket`: emit `is_closed = True` for the old bar, persist to TSDB, and open the new bar with `O = H = L = C = px`.
  - **Late / Out-of-Order Trade (`bucket_start_ms < current_bucket`):** Within an `allowed_lateness` window (e.g., 5s), retain the last closed bar in RAM, patch its `H/L/C/V` (note: only update `close` if `ts_ms > last_trade_ts_in_bar`!), and emit a candle update flagged `is_correction = True`!

---

## 6. Deep Dive #2: WebSocket Sharding, Subscription Registry & Slow-Client Conflation (24–31 min)

### 6.1 Connection-Sharded vs. Symbol-Sharded WebSocket Gateways
- **Why NOT Symbol-Shard Client Connections?** A single retail user watches `["AAPL", "TSLA", "NVDA", "BTC-USD"]`. Symbol-sharding connections would force the client to open **4 separate WebSockets** (hitting browser 6-connection limits and multiplying mobile battery/TLS overhead!).
- **Winner — Connection-Sharded Gateways + Upstream Ref-Counted Symbol Subscriptions:**
  - Clients connect to *any* Gateway via L4 LB/GeoDNS (`1` WebSocket per user).
  - **Gateway `SubscriptionRegistry`:** Maintains two hash maps:
    - `symbol -> Set[client_id]` (for $O(\text{subscribers})$ fan-out)
    - `client_id -> Set[symbol]` (for $O(\text{user\_subs})$ cleanup on disconnect + enforcing max watchlist cap, e.g. 100 symbols).
  - **Upstream Ref-Counting (Stopping Broadcast Storms):** If Gateway #42 has 0 clients watching `ZBRA`, Gateway #42 **unsubscribes** from `ZBRA` at the Distributor tier—so obscure symbols never waste NIC bandwidth across all 150 gateways!

### 6.2 Slow-Client Conflation & Backpressure (Critical Interview Differentiator!)
Imagine `NVDA` fires `2,000` quote updates/sec during earnings, and a user is on a congested subway cellular link draining only `5 frames/sec`:
- **Naive Unbounded Queue:** Gateway buffers millions of stale quotes $\rightarrow$ **OOM crash** takes down 75,000 healthy users on the same gateway!
- **Naive Drop-Tail / Drop-Head:** Dropping blindly can leave the client displaying a stale `$120.00` price from 10 seconds ago while the market is `$125.00`!
- **Production Solution — `ConflatingClientQueue` (Last-Value-Wins per Symbol):**
  1. Each client session owns a **bounded conflation buffer** keyed by `(symbol, channel_type)` plus a FIFO notification ring (`deque`) of dirty keys.
  2. When a new `QUOTE` arrives for `NVDA`:
     - If `NVDA` is *already* pending in the client's buffer waiting to be flushed over the TCP socket, **overwrite the pending quote in-place** with the latest tick and increment `conflated_count += 1` (do *not* append a duplicate entry to the FIFO!).
     - Memory per client is strictly **$O(\text{subscribed\_symbols})$** (at most 1 pending quote per symbol—**impossible to OOM!**), and the slow client always receives the **freshest live price** as soon as its TCP socket becomes writable!
  3. **Hard Backpressure Eviction:** If total queued frames (e.g., non-conflated trades/candles) still exceed `max_queue_size` or the client fails to drain/ack heartbeats for `30s`, **disconnect the slow client cleanly** (`1008 Policy Violation / Slow Consumer`) and let it reconnect via Snapshot recovery.

```mermaid
flowchart LR
    Pub["Symbol Fan-Out\n(NVDA seq=101, 102, 103)"] --> Reg["SubscriptionRegistry\nNVDA -> {FastClient, SlowClient}"]
    Reg -->|"All ticks drained"| FastQ["FastClient Queue\n[101] -> [102] -> [103]"]
    Reg -->|"Socket busy: overwrite in-place!"| SlowQ["SlowClient Conflation Map\nNVDA: latest=103 (conflated=2)"]
    SlowQ -->|"Socket writable"| Sock["WebSocket Writer"]
```

---

## 7. Deep Dive #3: Snapshot + Delta Sequence Recovery (31–36 min)

WebSockets drop during mobile handoffs (Wi-Fi $\rightarrow$ 5G) or gateway rolling deploys. How do we prevent missing candles or stale prices without re-downloading all historical data?

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (last_seq=100)
    participant GW as WS Gateway
    participant Snap as Snapshot Service

    Note over C,GW: Network blip drops seq 101..104
    GW->>C: Delta(AAPL, seq=105)
    C->>C: Gap detected! (105 != 100 + 1) -> Buffer [105, 106...]
    C->>Snap: GET /v1/market/snapshot?symbol=AAPL
    Snap-->>C: Snapshot(AAPL, snapshot_seq=104, quote + open candle)
    C->>C: Apply Snapshot (state @ 104)
    C->>C: Discard buffered <= 104; Replay [105, 106...] -> Synced at 106!
```

### Three-Step Gap Reconciliation Protocol
1. **Gap Detection:** Client tracks `last_seq[symbol]`. Whenever `msg.seq_num > last_seq + 1` (or on fresh reconnect), client pauses rendering updates for that symbol and **buffers incoming live WebSocket deltas** in memory.
2. **Point-in-Time Snapshot Fetch:** Client calls `GET /v1/market/snapshot?symbol=AAPL` (or sends a `RESYNC` control frame over WS if the gateway holds a delta ring buffer of the last 1,000 ticks for fast in-band replay!).
3. **Deterministic Stitch:** Snapshot returns `(snapshot_seq, quote_state, active_candles)`. Client installs the snapshot, discards any buffered deltas with `seq_num <= snapshot_seq`, and applies remaining buffered deltas with `seq_num > snapshot_seq` in order.
   - **Thundering Herd Guard:** On mass reconnect (e.g., gateway node restart of 75K clients), clients apply **exponential backoff + random jitter (`0–3s`)** before calling `GET /snapshot`, and CDN/Redis caches snapshots for `100–250 ms`!

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class FeedNormalizer {
        -Map~String, int~ lastExchangeSeq
        +normalize(RawFeedTick) Optional~NormalizedTick~
    }
    class CandleAggregator {
        -int[] intervalsSec
        -Map~Tuple, CandleBar~ activeBars
        +onTrade(NormalizedTick) List~CandleUpdate~
    }
    class SymbolPubSubBroker {
        -Map~String, int~ symbolSeq
        -Map~String, Deque~ deltaRings
        -Map~String, L1Snapshot~ latestSnapshots
        -List~WebSocketGatewayShard~ gateways
        +publish(NormalizedTick) SequencedMarketEvent
        +getSnapshot(String symbol) MarketSnapshot
        +getDeltasSince(String symbol, int fromSeq) List~SequencedMarketEvent~
    }
    class SubscriptionRegistry {
        -Map~String, Set~String~~ symbolToClients
        -Map~String, Set~String~~ clientToSymbols
        -int maxSubsPerClient
        +subscribe(String clientId, String symbol) bool
        +unsubscribe(String clientId, String symbol) void
        +removeClient(String clientId) Set~String~
        +getSubscribers(String symbol) Set~String~
    }
    class ConflatingClientQueue {
        -int maxPendingFrames
        -Map~String, SequencedMarketEvent~ pendingQuotes
        -Deque~String~ dirtySymbols
        -Deque~SequencedMarketEvent~ nonConflatedQueue
        +enqueue(SequencedMarketEvent) bool
        +drain(int maxFrames) List~SequencedMarketEvent~
    }
    class WebSocketGatewayShard {
        -SubscriptionRegistry registry
        -Map~String, ConflatingClientQueue~ clientQueues
        +connect(String clientId) void
        +disconnect(String clientId) void
        +onMarketEvent(SequencedMarketEvent) void
        +pollClient(String clientId, int maxFrames) List~SequencedMarketEvent~
    }

    FeedNormalizer --> SymbolPubSubBroker : normalized ticks
    SymbolPubSubBroker --> CandleAggregator : trade stream
    SymbolPubSubBroker --> WebSocketGatewayShard : fan-out
    WebSocketGatewayShard --> SubscriptionRegistry
    WebSocketGatewayShard --> ConflatingClientQueue : per-client
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Exact Fixed-Point Parsing (`FeedNormalizer`):** Converts heterogeneous string/decimal/scale-4 exchange payloads into integer `price_ticks` without ever touching IEEE-754 `float`, while deduplicating redundant `Line A / Line B` feed ticks.
2. **Bidirectional O(1) Subscription Index (`SubscriptionRegistry`):** `symbol -> clients` enables instant fan-out, while `client -> symbols` guarantees leak-free cleanup on client disconnect and ref-counted upstream unsubscription.
3. **Last-Value-Wins Conflation Queue (`ConflatingClientQueue`):** Collapses bursts of `QUOTE` updates per symbol in-place (`conflated_count += 1`) so slow consumers have bounded $O(\text{symbols})$ memory and zero stale lag, while isolating `CANDLE` / `TRADE` events or evicting severely stalled clients (`SlowConsumerError`).
4. **In-Memory Delta Ring + Point-in-Time Snapshot (`SymbolPubSubBroker` + `SnapshotRecoveryService`):** Guarantees every client can verify `seq_num` continuity and stitch missed gaps cleanly without missing or double-applying ticks.

*(See runnable reference implementation in [real_time_stock_price_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/real_time_stock_price_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Market Open (`09:30 ET`) & Close (`16:00 ET`) Warmup:** Pre-warm WebSocket gateway autoscaling at `09:00 ET` (never wait for reactive CPU autoscaling at `09:30:01`!) and pre-allocate connection pools.
- **Golden Signals:** `tick_ingest_to_ws_emit_p99_ms`, `conflation_ratio` (jumps during volatility—expected!), `slow_client_evictions_per_sec`, `snapshot_recovery_qps`, and per-exchange feed silence heartbeats (detect dead multicast line in `< 1s`).
- **Entitlements / Delayed Data:** Retail users without real-time SIP entitlements receive 15-minute delayed data via a delayed Kafka consumer group offset—reusing 100% of the same WebSocket & OHLCV pipeline!

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why not push WebSocket updates directly from Kafka to clients?**
   - Kafka consumers are designed for partition throughput (tens of connections), not `10M` untrusted internet WebSocket connections with slow TCP drains, TLS termination, and per-user symbol filtering.
2. **What if 5M clients all subscribe to `AAPL` (extreme hot symbol)?**
   - `AAPL` fans out from 1 Kafka partition $\rightarrow$ Distributor tier $\rightarrow$ 150 WS Gateways (only 1 copy per gateway!). Each gateway writes locally to its subscribed sockets using `ConflatingClientQueue` and optional shared JSON byte-buffer serialization (serialize `AAPL` payload **once** per batch, send the same bytes to 50K sockets!).
3. **How do you serialize once instead of 50,000 times per tick?**
   - Pre-serialize the canonical JSON/Protobuf frame at the Distributor or once per Gateway batch (unless per-client `conflated_count` differs, in which case cache the base payload and only patch slow clients).
4. **How do you handle `QUOTE` conflation vs `TRADE` / `CANDLE` updates?**
   - **Quotes** are idempotent state snapshots—only the latest `bid/ask` matters, so conflate aggressively! **Trades** (time & sales tape) are discrete events—either keep a small bounded ring or roll into `CANDLE` updates for retail UIs.
5. **What happens during a stock split (e.g., 10-for-1 NVDA split) to historical OHLCV candles?**
   - Store **unadjusted raw bars** as immutable truth, and apply a **corporate-actions adjustment multiplier table** (`split_factor`) at query/read time or maintain a derived split-adjusted materialized view—never mutate raw historical trade records!
6. **How do you handle extended-hours vs regular-hours (`09:30–16:00 ET`) candles?**
   - Tag every tick with `session = PRE | REGULAR | AFTER`; tag `CandleBar` or aggregate separate session views so daily `1d` bars don't mix thin pre-market wicks unless the user selects "Extended Hours".
7. **How does a client recover if it fell behind by 50,000 ticks (delta ring buffer evicted)?**
   - `get_deltas_since(seq)` sees `seq < oldest_ring_seq` and returns `DELTA_TOO_OLD`; client automatically falls back to `GET /v1/market/snapshot` + live WS delta stitching!
8. **How do you handle WebSocket gateway deploys without disconnecting 75,000 clients simultaneously?**
   - Drain gateways gradually (1–2% of fleet at a time), send a graceful `RECONNECT_NOW` control frame with random jitter (`0–10s`) before closing TCP, and let clients connect to healthy gateways before terminating the pod.
9. **How do you prevent unauthenticated bots from opening 1M WebSockets and subscribing to everything?**
   - Authenticate JWT during the HTTP `Upgrade: websocket` handshake, enforce per-IP connection rate limits at L7/WAF, and cap `max_symbols_per_connection` inside `SubscriptionRegistry`.
10. **Why integer `price_ticks` instead of `float` for OHLCV & VWAP?**
    - Floating-point rounding drifts when summing millions of `price * volume` notionals for daily VWAP and causes false equality mismatches on tick-level charts. Integer `price_ticks` + integer division (`notional_sum // volume`) stays exact.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our Real-Time Stock Price System ingests heterogeneous exchange feeds into a **Feed Normalizer** that deduplicates A/B lines, converts prices to **exact integer ticks**, and assigns **per-symbol monotonic sequence numbers**. A **symbol-partitioned Pub/Sub backbone** feeds both a stateful **OHLCV + VWAP Candle Aggregator** (with late-tick corrections) and **connection-sharded WebSocket Gateways** using **ref-counted upstream subscriptions**. Inside each gateway, an $O(1)$ **`SubscriptionRegistry`** routes ticks into **per-client `ConflatingClientQueue`s** (last-value-wins for quotes + bounded eviction) so slow mobile clients never OOM the server, while **Snapshot + Delta Sequence Recovery** guarantees gap-free charts across reconnects."*
