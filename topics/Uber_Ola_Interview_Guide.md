# Uber / Ola (Geospatial Indexing & Driver Matching) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can lead a 45-minute System Design interview for **Uber / Ola Ride-Hailing (Real-Time Location Ingestion, Geospatial Indexing, Driver Dispatch/Matching, Dynamic Surge Pricing, and Trip Lifecycle)** from scratch—covering **HLD**, **Geohash vs S2 vs Uber H3**, **Why QuadTree Fails at 1M Updates/Sec**, **Distributed DISCO Dispatch & Exclusive Driver Offers**, **Ring-Sharded Geo Clusters**, and **clean LLD**—without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Framing** | Functional (`driver location stream`, `fare/ETA estimate`, `request ride`, `match & exclusive offer`, `trip lifecycle`), Non-functional (`< 1–3s` match latency, **1M+ driver GPS pings/sec**, **never assign 1 driver to 2 riders**, AP for location pings vs CP for trip/offer acceptance), **Focus on Dispatch & Geo**. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `5M` active drivers pinging every `4s` = **`1.25M` GPS writes/sec**! Memory (`5M * 100B = 500 MB` live state), `20M` rides/day (`~230` avg, `~2,000` peak rides/sec), network bandwidth (`~80 MB/s` location stream). |
| **09–13 min** | **3. API Design & Data Model** | WebSocket/gRPC (`StreamDriverLocation`, `RideOfferPush`), REST (`POST /rides/estimate`, `POST /rides`, `POST /drivers/offers/{id}/accept`, `POST /trips/{id}/complete`), Redis Geo/H3 index vs Cassandra location history vs PostgreSQL/Spanner trip DB. |
| **13–19 min** | **4. High-Level Architecture** | Persistent WebSocket Gateway -> Location Ingestion Service -> Ring-Sharded Geo Index (H3/S2 in RAM/Redis) -> Dispatch/Matching Engine (DISCO) + ETA Matrix Service + Surge Pricing Engine -> Trip Service (ACID) + Kafka. |
| **19–27 min** | **5. Deep Dive #1: Geospatial Indexing (H3 / S2 vs Geohash vs QuadTree)** | Why **SQL `BETWEEN lat/lng`** & **QuadTrees** struggle with `1.25M` updates/sec, **Geohash** edge/pole distortion, **Google S2** vs **Uber H3 Hexagons** (uniform neighbor distance, `k-ring` query, zero diagonal edge-distortion, `H3 res 7/8/9` sizing). |
| **27–35 min** | **6. Deep Dive #2: Driver Matching, Exclusive Offers & Double-Dispatch Prevention** | Multi-stage Dispatch: `(1) H3 k-ring candidate lookup -> (2) Road-network ETA ranking (not straight-line Haversine!) -> (3) Sequential/Batched Exclusive Offer with 15s TTL -> (4) Atomic Driver Lock` (preventing 2 riders claiming 1 driver). |
| **35–38 min** | **7. Deep Dive #3: Surge Pricing, Batched Matching & Trip State Machine** | Supply/Demand ratio per **H3 cell** (`res 7` / `~5 km^2`) with temporal smoothing, **Batched Matching (every 2s)** vs Greedy Immediate Matching, Trip State Machine & Payment/Receipt via Kafka. |
| **38–43 min** | **8. LLD (Low-Level Design)** | Class diagram, `GeoIndexer` (`HexGridIndex` with `k-ring` neighbor lookup), `ETACalculator` & `DriverScoringStrategy`, `DispatchMatcher` (atomic `OFFERED` driver lock + `15s` TTL expiry + fallback next driver), `TripService`. |
| **43–45 min** | **9. Edge Cases & Rapid-Fire Q&A** | Driver goes offline mid-offer, two riders request same lone driver simultaneously, Manhattan skyscraper GPS drift / map-matching, driver drives across cell boundary, rider cancels after pickup. |

---

## 1. Requirements & Core Framing (00–05 min)

### Functional Requirements (FR)
1. **Real-Time Driver Telemetry:** Active drivers stream `(lat, lng, bearing, speed, status)` every `3–5 seconds`. Riders see nearby moving cars on the map.
2. **Upfront Fare & ETA Estimate:** Given `(pickup, dropoff, ride_tier)`, compute ETA and upfront price (incorporating dynamic surge multiplier).
3. **Ride Request & Driver Matching:** Match a rider with the optimal nearby `AVAILABLE` driver, send an exclusive `15-second` ride offer, and fall back seamlessly to the next candidate on decline/timeout.
4. **Trip Lifecycle Management:** Track state transitions (`REQUESTED -> OFFERING -> ACCEPTED -> ARRIVING -> IN_PROGRESS -> COMPLETED` or `CANCELLED`), persisting trip ledger & triggering payment.

### Non-Functional Requirements (NFR)
1. **Extreme Write Throughput for Location Pings:** `1M+ GPS updates/sec` with `< 50 ms` ingestion latency. Eventual consistency (`1–2s` staleness) is fine for map pins.
2. **Strong Consistency on Driver Assignment (Zero Double-Dispatch):** A driver can **NEVER** be `OFFERED` or `ON_TRIP` for two riders simultaneously!
3. **Low Matching Latency:** `< 1–3 seconds` from ride request to pushing the offer to the best driver.
4. **Regional Isolation & High Availability (`99.99%`):** City/region failures must be isolated (e.g., NYC dispatch cluster independent of London).

> **Interview Tip — Nail the CAP Split in 10 Seconds:**
> *"Location updates (`1.25M writes/sec`) are ephemeral and overwritten every 4 seconds—we keep them in **sharded in-memory / Redis geo indexes** (AP, ultra-fast, async Kafka dump to cold storage for ML/analytics). In contrast, **Driver Offer Locking and Trip State** are strongly consistent (**CP**)—we never assign one driver to two riders."*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

1. **Location Ingestion QPS & Bandwidth:**
   - `5,000,000` active drivers online at peak, pinging every `4 seconds`.
   - Write QPS = $5{,}000{,}000 / 4 = \mathbf{1{,}250{,}000\text{ GPS updates/sec}}$!
   - Payload per ping (`driver_id` 16B, `lat/lng` 16B, `bearing/speed/ts` 16B + protocol overhead $\approx 64\text{ B}$) $\implies 1.25\text{M} \times 64\text{ B} = \mathbf{80\text{ MB/s}}$ ingress!
2. **In-Memory Geo Index Sizing:**
   - Only **live** driver state needs to sit in the Geo Index: $5\text{M} \times 128\text{ bytes} \approx \mathbf{640\text{ MB}}$ total across the entire planet!
   - *Takeaway:* **All active drivers on Earth fit in RAM on a handful of sharded nodes**! The challenge is **update throughput (`1.25M/sec`)** and **city hotspots**, not RAM capacity.
3. **Trip QPS & Storage:**
   - `20M` completed rides/day $\approx \mathbf{230\text{ rides/sec}}$ avg, **`~2,000 rides/sec` peak**.
   - `1` trip record $\approx 1\text{ KB} \implies 20\text{ GB/day} \approx \mathbf{7.3\text{ TB/year}}$ in sharded SQL (`CockroachDB`/`PostgreSQL` partitioned by `city_id, trip_id`).

---

## 3. API Design & Data Model (09–13 min)

### Core APIs (HTTP + Persistent WebSocket/gRPC Stream)

```text
# 1. Persistent Bi-Directional WebSocket / gRPC Stream (Driver App <-> Gateway)
Client -> Server: LocationPing { driver_id, lat, lng, bearing, timestamp_ms }
Server -> Client: RideOfferPush { offer_id, trip_id, pickup_lat, pickup_lng, eta_sec, fare_cents, expires_at_ms }

# 2. Rider REST APIs
POST /v1/rides/estimate
  Body: { pickup: {lat, lng}, dropoff: {lat, lng}, tier: "UBER_X" }
  -> 200 { fare_token, upfront_cents, surge_multiplier: 1.4, eta_minutes: 4 }

POST /v1/rides   (Header: Idempotency-Key: uuid)
  Body: { rider_id, pickup, dropoff, fare_token }
  -> 202 Accepted { trip_id, status: "MATCHING" }

# 3. Driver Offer Response (CP, Atomic)
POST /v1/drivers/offers/{offer_id}/respond
  Body: { driver_id, decision: "ACCEPT" | "DECLINE" }
  -> 200 { trip_id, status: "ACCEPTED", rider_info }
  # 409 / 410 if 15s offer already expired!
```

### Polyglot Storage & Geo Data Model

| Store | Purpose | Key / Partitioning |
| :--- | :--- | :--- |
| **In-Memory / Redis Geo Cluster** (Sharded by `city_id` / `H3 res 5` parent cell) | Live driver `(lat, lng, h3_cell, status, last_ping_ms)` | `H3_cell_res8 -> Set<driver_id>`, `driver:{id} -> Hash{lat, lng, state, lock_trip_id}` (TTL `30s` auto-evicts offline drivers!) |
| **PostgreSQL / Spanner** (Sharded by `city_id`) | Trips, Payments, Ride Offers | `trips(trip_id PK, rider_id, driver_id, status, fare_cents, version)` |
| **Cassandra / ClickHouse** | Historical GPS breadcrumbs (`time-series`) | `PK: (driver_id, date_bucket), CK: timestamp_ms` (for dispute replay & route maps) |

---

## 4. High-Level Architecture (13–19 min)

```mermaid
flowchart TB
    Driver["Driver App (WebSocket)"] <--> WSGW["WebSocket Gateway<br/>(Sticky Connection Registry)"]
    Rider["Rider App"] --> APIGW["API Gateway"]

    WSGW -->|"1.25M GPS pings/sec"| LocIngest["Location Ingestion Service"]
    LocIngest -->|"Update H3 Cell + Driver State"| GeoIdx[("Sharded Geo Index<br/>(H3 Cells in RAM / Redis Cluster)")]
    LocIngest -->|"Async Stream"| Kafka[("Kafka: gps.breadcrumbs")]

    APIGW --> TripSvc["Trip Service (CP / ACID)"]
    TripSvc -->|"Request Match"| Dispatch["DISCO Dispatch / Matching Engine"]
    Dispatch -->|"1. K-Ring Lookup"| GeoIdx
    Dispatch -->|"2. Road ETA Matrix"| Routing["Routing / ETA Service (OSRM/Valhalla)"]
    Dispatch -->|"3. Surge Factor"| Surge["Surge Pricing Engine<br/>(Supply/Demand per H3 Cell)"]
    Dispatch -->|"4. Atomic Lock + Push Offer"| WSGW

    TripSvc <--> TripDB[("Trip DB (ACID)")]
    Kafka --> Surge
    Kafka --> BreadcrumbDB[("Cassandra GPS History")]
```

### Matching & Exclusive Driver Offer Sequence

```mermaid
sequenceDiagram
    participant R as Rider App
    participant TS as Trip Service
    participant D as Dispatch Engine
    participant G as Geo Index + Driver Lock
    participant ETA as Road ETA Service
    participant Drv as Driver App (via WS)

    R->>TS: POST /rides (Idempotency-Key)
    TS->>TS: Persist Trip(status=MATCHING)
    TS->>D: MatchDriver(trip_id, pickup)
    D->>G: Query AVAILABLE drivers in H3 k-ring (k=0..2)
    G-->>D: 18 candidate drivers
    D->>ETA: Batch compute road-network ETAs(candidates -> pickup)
    ETA-->>D: Ranked [D1 (2.1m), D2 (3.4m), D3 (4.0m)]

    D->>G: Atomic Lock: SET driver:D1:state = OFFERED (trip_id, TTL=15s) IF state == AVAILABLE
    G-->>D: Lock Acquired for D1!
    D->>Drv: Push RideOffer(offer_id, TTL=15s)

    alt Driver D1 Accepts within 15s
        Drv->>TS: POST /offers/{id}/accept
        TS->>G: Transition D1 state OFFERED -> ON_TRIP
        TS->>TS: Update Trip(ACCEPTED, driver=D1)
        TS-->>R: WS Push: Driver D1 arriving in 2 min!
    else D1 Declines or 15s Timer Expires
        D->>G: Release D1 (OFFERED -> AVAILABLE) & Lock D2!
        D->>Drv: Push RideOffer to D2
    end
```

---

## 5. Deep Dive #1: Geospatial Indexing — Why Uber H3 Wins (19–27 min)

### 5.1 Comparing the 4 Spatial Index Options

| Approach | How It Works | Verdict for Ride-Hailing |
| :--- | :--- | :--- |
| **1. SQL `BETWEEN lat AND lng`** | 2 B-Tree indexes or R-Tree (`PostGIS`). | **Too slow for writes:** Updating 1.25M rows/sec in a disk B-Tree/R-Tree locks pages and thrashes IOPS. |
| **2. QuadTree (In-Memory)** | Recursively splits 2D space into 4 quadrants when density exceeds `N` drivers. | **Great for static POI (Yelp), bad for moving cars:** At `1.25M` writes/sec, constant node splits/merges + tree rebalancing cause lock contention! |
| **3. Geohash (Base32 Grid)** | Interleaves lat/lng bits into string prefix (`9q8yy`). | **Boundary & Shape Flaws:** Rectangular cells distort near poles, and neighboring cells can have **completely different prefixes** (edge-of-cell neighbor search needs 8 neighbor prefixes; diagonal neighbors are $\sqrt{2}\times$ farther than orthogonal ones!). |
| **4. Uber H3 (Hexagonal Hierarchical Grid — Recommended!)** | Projects Earth onto an icosahedron divided into **hexagons** (`Res 0..15`). | **Gold Standard:** Every hexagon has **6 equidistant neighbors** (no diagonal distortion!), `k-ring(cell, k)` gives smooth circular expansion, and cell IDs are `64-bit uint64` integers (`O(1)` hash map updates!). |

### 5.2 Picking H3 Resolution & Cell Hopping
- **H3 Resolution 8 (`~0.74 km²`, edge `~461 m`):** Ideal for **Driver Matching**!
  - `k-ring(k=1)` covers `1 + 6 = 7` hexes (`~5 km²`, `~1.4 km` radius).
  - `k-ring(k=2)` covers `19` hexes (`~14 km²`, `~2.3 km` radius).
- **H3 Resolution 7 (`~5.16 km²`, edge `~1.22 km`):** Ideal for **Surge Pricing Aggregation** (smooth enough sample size per cell without hyper-local noise).
- **Driver Moves Across Cells (`O(1)` Update):**
  - Store `driver_current_cell[driver_id] = old_h3`.
  - When a new ping maps to `new_h3 == old_h3` (**90% of pings!**), just update `(lat, lng, ttl)`—**zero index set moves!**
  - Only when `new_h3 != old_h3`: `SREM cell:old driver_id` and `SADD cell:new driver_id`.

---

## 6. Deep Dive #2: Matching, Road ETA & Zero Double-Dispatch (27–35 min)

### 6.1 Straight-Line Distance Lies! (Haversine vs. Road Network ETA)
- A driver `200m` away across a river or highway median might take **12 minutes** to reach the rider, while a driver `800m` away on the same street takes **2 minutes**!
- **Two-Stage Filtering:**
  1. **Coarse Spatial Filter (`< 2 ms`):** Fetch up to `50` `AVAILABLE` drivers in `H3 k-ring(k=1..3)` from in-memory Geo Index.
  2. **Fine Road-Network ETA (`< 15 ms`):** Send `(driver_locs -> pickup)` to the **Routing / ETA Matrix Service** (Contraction Hierarchies on OpenStreetMap road graph + real-time traffic speeds derived from live driver GPS!). Rank by **actual driving ETA** (plus fairness/idle-time tie-breaker).

### 6.2 Preventing Double-Dispatch (Atomic Driver Lock)
Suppose Rider A and Rider B both request rides near Driver D1 at the exact same millisecond:
- **Atomic CAS State Transition on Driver:**
  - Driver states: `OFFLINE | AVAILABLE | OFFERED | ON_TRIP`.
  - Dispatch runs atomic Lua / CAS:
    `SET driver:{D1}:lock {trip_id} NX PX 15000` (AND updates `driver.status = OFFERED` atomically).
  - Rider A's matcher acquires `D1`; Rider B's matcher fails CAS on `D1` immediately and picks `D2` in `< 1 ms`!
- **Sequential vs. Parallel Offers:**
  - **Sequential Exclusive Offer (`15s` TTL):** Simplest, guarantees 0 disappointed drivers. If D1 declines or times out, release `D1` (or put D1 on a brief cooldown if declined/timed out) and offer to `D2`.
  - **Global Batched Matching (2-second windows — Uber's production upgrade!):**
    - *Why?* Greedy first-come-first-served matching is sub-optimal (`Rider 1` grabs `Driver A` 3m away, leaving `Rider 2` with `Driver B` 10m away, when swapping saves total wait time!).
    - **Batching** collects open ride requests & available drivers in a city cell every **`2 seconds`** and solves **Minimum-Cost Bipartite Matching (Hungarian / Min-Cost Max-Flow)** minimizing total global pickup ETA!

---

## 7. Deep Dive #3: Surge Pricing & Reliability Edge Cases (35–38 min)

1. **Dynamic Surge Pricing:**
   - Stream `RideRequested` (demand) and `DriverHeartbeat` (supply) into **Flink / Kafka Streams** grouped by `H3_res7` cell over a `1–2 min` sliding window.
   - Apply **spatial smoothing** across neighboring H3 cells (prevents a `3.0x` cliff right across the street from `1.0x`) + **temporal EMA** (prevents sudden flickers).
   - **Fare Lock Token:** `POST /rides/estimate` returns a signed `fare_token` (`TTL = 3 min`) locking the quoted price so surge changes while the rider taps "Confirm" don't surprise them!
2. **Stale Offline Driver Eviction:**
   - Drivers lose cell signal in tunnels or force-kill the app without calling `GoOffline()`.
   - Every GPS ping refreshes `driver:{id}` TTL to **`30 seconds`**. If silent for `> 30s`, the driver is automatically excluded from matching!

---

## 8. Low-Level Design (LLD) (38–43 min)

### Class Diagram

```mermaid
classDiagram
    class DriverStatus {
        <<enumeration>>
        OFFLINE
        AVAILABLE
        OFFERED
        ON_TRIP
    }

    class GeoIndex {
        <<interface>>
        +upsert_driver(driver_id, lat, lng)
        +remove_driver(driver_id)
        +find_nearby(lat, lng, max_rings) List~str~
    }

    class HexGridGeoIndex {
        -float _cell_size_deg
        -Dict~Tuple~int,int~, Set~str~~ _cells
        -Dict~str, Tuple~int,int~~ _driver_cell
        +lat_lng_to_cell(lat, lng) Tuple~int, int~
        +k_ring(center_cell, k) List~Tuple~int, int~~
    }

    class ETAService {
        <<interface>>
        +estimate_eta_sec(from_loc, to_loc) int
    }

    class DispatchMatcher {
        -GeoIndex _geo
        -ETAService _eta
        -Dict~str, DriverState~ _drivers
        -Dict~str, RideOffer~ _offers
        -ClockSource _clock
        +register_driver_ping(driver_id, lat, lng)
        +request_match(trip) Optional~RideOffer~
        +respond_to_offer(offer_id, driver_id, accept) Trip
        +expire_timed_out_offers() List~Trip~
    }

    class Trip {
        +str trip_id
        +str rider_id
        +Optional~str~ driver_id
        +TripStatus status
        +int fare_cents
        +Set~str~ rejected_driver_ids
    }

    HexGridGeoIndex ..|> GeoIndex
    DispatchMatcher --> GeoIndex
    DispatchMatcher --> ETAService
    DispatchMatcher *-- Trip
```

### Key LLD Highlights
1. **Clean Spatial Index Abstraction (`GeoIndex` / `HexGridGeoIndex`):** Models H3-style axial hex coordinates `(q, r)` with `k_ring()` concentric ring expansion and `O(1)` incremental cell migration (`if new_cell == old_cell: skip set move`).
2. **Atomic Driver Lock + Cooldown Exclusion:** `DispatchMatcher` locks candidate drivers via atomic `AVAILABLE -> OFFERED` transition (`driver_lock`). If a driver declines or times out, `trip.rejected_driver_ids` prevents re-offering the exact same trip to that driver!
3. **Stale Ping Exclusion & Offer Expiry Fallback:** Drivers whose `last_ping_ms` exceeds `30s` are ignored during candidate selection, and `expire_timed_out_offers()` releases timed-out `OFFERED` drivers back to `AVAILABLE` and automatically dispatches the next-best candidate!

> **Reference Implementation:** See [uber_ola_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/uber_ola_lld.py) for a complete, runnable Python implementation with Hex-Grid `k-ring` geospatial indexing, incremental cell migration, road-factor ETA ranking, atomic exclusive driver locking, 15s offer timeout + fallback to next-best driver, surge calculation, and a 20-rider concurrent dispatch test proving zero double-dispatch.

---

## 9. Edge Cases & Rapid-Fire Tricky Follow-ups (43–45 min)

1. **Q: "What if a driver accepts an offer at `t = 15.05s`, the exact moment the server timed it out and offered to Driver 2?"**
   - *A:* The `accept` endpoint performs an atomic CAS check on `(offer_id, status == PENDING)`! If the timeout reaper already flipped `offer.status = EXPIRED`, `accept` returns `410 OFFER_EXPIRED` so Driver 1 never starts driving toward a rider assigned to Driver 2!
2. **Q: "What happens in dense hotspots like an Airport (500 drivers waiting in one parking lot)?"**
   - *A:* Normal `k-ring` spatial proximity breaks down when 500 drivers share the same `H3` cell! Switch Airports/Stadiums to a **Virtual FIFO Queue** (geofenced polygon): drivers join a FIFO queue upon entering the staging lot, and dispatch assigns the head-of-queue driver rather than nearest-GPS-jitter.
3. **Q: "How do you handle GPS jitter / tall buildings ('urban canyon' placing driver on wrong side of highway)?"**
   - *A:* Run **Map Matching (HMM / Viterbi algorithm)** using the driver's last 3–5 pings `(lat, lng, bearing, speed)` snapped onto the directed road graph so a driver heading North on an elevated highway isn't matched to a pickup on the street underneath!
4. **Q: "Why not store all 5M driver locations in a single Redis instance?"**
   - *A:* Single-threaded Redis tops out at `~100k–150k` writes/sec, whereas we have **`1.25M` GPS pings/sec**! You MUST shard the Geo Index across cities/regions (`us-east-nyc`, `us-west-sf`, `ap-south-blr`) and further partition mega-cities by `H3 resolution-4` parent cell across multiple Redis/in-memory Ring shards.
5. **Q: "What if a rider cancels AFTER the driver has already driven 4 minutes toward pickup?"**
   - *A:* Track `trip.accepted_at_ms` and driver distance traveled. If `now - accepted_at > grace_period` (e.g., `2 min`), Trip Service applies a deterministic **cancellation fee** policy and transitions `Trip -> CANCELLED` while atomically freeing the driver back to `AVAILABLE`.
