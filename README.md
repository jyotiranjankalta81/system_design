# System Design & Low-Level Design (LLD) Interview Prep Hub

A structured, interview-ready repository of **69 complete System Design & LLD problems** (**44 High-Level + Python LLD Blueprints** and **25 Java Machine Coding Suites**), organized for fast lookup and progressive study.

All study guides and runnable code files live inside [`topics/`](topics/), while this root `README.md` acts as your **master roadmap, priority guide, and quick-access index**.

---

## Repository Structure

```text
system_design_principle/
├── README.md                          # Master roadmap, priorities, study order & file index (this file)
└── topics/                            # Single folder containing all guides & implementations
    ├── *_Interview_Guide.md           # 44 HLD + LLD 45-minute interview blueprints
    ├── *_lld.py                       # 44 runnable Python LLD implementations + unit/concurrency tests
    └── lld/                           # 25 Java LLD & Machine Coding problems (#76–#100)
        ├── README.md                  # Java LLD suite index & batch runner
        ├── 76_parking_lot/            # Interview Guide (.md) + Thread-safe Java (.java)
        └── ... (through 100_rule_engine/)
```

---

## Priority Levels & How to Use This Repo

| Priority | Meaning | Target Audience / When to Study |
| :---: | :--- | :--- |
| **P0** | **Core Must-Know** | Essential building blocks & highest-frequency interview questions. Master these first—every later topic builds on them. |
| **P1** | **High Priority** | Very common in senior backend, product, FinTech, and distributed systems rounds. |
| **P2** | **Specialized / Senior+** | Deep domain systems (FinTech reconciliation/audit, CI/CD, orchestration, exchange matching) and complex OOP/engine machine coding. |

### Recommended Study Workflow (Per Topic — ~60–90 min)
1. **Read the 45-Minute Blueprint (`*_Interview_Guide.md`)** — Follow the timed pacing map (Requirements -> Math -> API -> HLD -> Deep Dives -> LLD -> Edge Cases).
2. **Sketch Before Peeking** — Draw the HLD boxes and class diagram yourself after reading Section 1–3, then compare with the guide.
3. **Run & Trace the Implementation (`*_lld.py` or `*.java`)** — Execute the self-test suite, read the concurrency/locking guards, and trace edge cases.

### Quick Run Commands

```bash
# Run any Python HLD/LLD implementation + built-in tests
python3 topics/url_shortener_lld.py

# Run any Java LLD problem (#76–#100)
javac -d /tmp/lld_run topics/lld/76_parking_lot/ParkingLotSystem.java && java -cp /tmp/lld_run ParkingLotSystem
```

---

## Time-Boxed Study Tracks

Pick a track based on your interview timeline:

| Track | Duration | Scope | Focus |
| :--- | :---: | :--- | :--- |
| **Sprint Track** | **2 Weeks** | All **P0** topics (15 HLD + 8 Java LLD) | Phase 1 (`#1–#5, #7`), Phase 2 (`#8, #10`), Phase 3 (`#15, #16, #18`), Phase 4 (`#19, #21, #22`), Phase 5 (`#28, #32`) + top Java LLD (`#76, #78, #80, #83, #84, #85, #86, #89`). |
| **Standard Track** | **4 Weeks** | **P0 + P1** topics (36 HLD + 18 Java LLD) | Phases 1–6 (all P0 & P1) + Java LLD Tiers A, B, and core Tier C. |
| **Complete Mastery** | **6–8 Weeks** | **All 69 Topics** (44 HLD + 25 Java LLD) | Every guide and runnable test suite in Phases 1–7 in exact sequential order. |

---

## Ordered Study Roadmap

Follow Phases **1 → 7** in order. Earlier phases teach primitives (hashing, rate limiting, caching, consensus, queues, double-entry ledgers) that are directly reused in later product and domain architectures.

---

### Phase 1: Core Primitives & Edge Infrastructure (Start Here)

Build mastery over foundational 45-minute interviews and edge traffic management.

| Order | Priority | Topic | Key Concepts & Patterns | Interview Guide | Runnable Code |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **1** | **P0** | **URL Shortener** | Base62 encoding, KGS, read-heavy caching, 301 vs 302, partitioning | [URL_Shortener_Interview_Guide.md](topics/URL_Shortener_Interview_Guide.md) | [url_shortener_lld.py](topics/url_shortener_lld.py) |
| **2** | **P0** | **Distributed ID Generator** | Snowflake bits, clock skew, HLC, TrueTime, lease-based worker IDs | [Distributed_ID_Generator_Interview_Guide.md](topics/Distributed_ID_Generator_Interview_Guide.md) | [distributed_id_generator_lld.py](topics/distributed_id_generator_lld.py) |
| **3** | **P0** | **Distributed Rate Limiter** | Token bucket, sliding window log/counter, Redis Lua atomicity, fail-open | [Distributed_Rate_Limiter_Interview_Guide.md](topics/Distributed_Rate_Limiter_Interview_Guide.md) | [distributed_rate_limiter_lld.py](topics/distributed_rate_limiter_lld.py) |
| **4** | **P0** | **Load Balancer** | L4 vs L7, Consistent Hashing, P2C, active/passive health checks, circuit breaking | [Load_Balancer_Interview_Guide.md](topics/Load_Balancer_Interview_Guide.md) | [load_balancer_lld.py](topics/load_balancer_lld.py) |
| **5** | **P0** | **API Gateway** | Control vs Data plane, radix-trie routing, JWT/JWKS, throttling, load shedding | [API_Gateway_Interview_Guide.md](topics/API_Gateway_Interview_Guide.md) | [api_gateway_lld.py](topics/api_gateway_lld.py) |
| **6** | **P1** | **Centralized Auth System** | OAuth2, OIDC, JWT + refresh token rotation, SSO, RBAC, revocation | [Centralized_Auth_System_Interview_Guide.md](topics/Centralized_Auth_System_Interview_Guide.md) | [centralized_auth_system_lld.py](topics/centralized_auth_system_lld.py) |
| **7** | **P0** | **Distributed Cache** | LRU/LFU, consistent hashing, stampede/penetration/avalanche, write-through/back | [Distributed_Cache_Interview_Guide.md](topics/Distributed_Cache_Interview_Guide.md) | [distributed_cache_lld.py](topics/distributed_cache_lld.py) |

---

### Phase 2: Distributed Storage, Locking & Coordination

Learn partitioning, replication, consensus, leases, and failure recovery.

| Order | Priority | Topic | Key Concepts & Patterns | Interview Guide | Runnable Code |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **8** | **P0** | **Distributed Key-Value Store** | Consistent hashing + vnodes, tunable quorum (`N/W/R`), vector clocks, hinted handoff, Merkle trees, LSM-tree | [Distributed_Key_Value_Store_Interview_Guide.md](topics/Distributed_Key_Value_Store_Interview_Guide.md) | [distributed_key_value_store_lld.py](topics/distributed_key_value_store_lld.py) |
| **9** | **P1** | **Distributed KV Store (Alt Deep Dive)** | Complementary Dynamo/Cassandra blueprint with deep quorum math, gossip/Phi accrual & compaction edge cases | [Distributed_KV_Store_Interview_Guide.md](topics/Distributed_KV_Store_Interview_Guide.md) | [distributed_kv_store_lld.py](topics/distributed_kv_store_lld.py) |
| **10** | **P0** | **Distributed Locking System** | Leases, monotonic fencing tokens, Redlock vs ZooKeeper/etcd, split-brain prevention | [Distributed_Locking_System_Interview_Guide.md](topics/Distributed_Locking_System_Interview_Guide.md) | [distributed_locking_lld.py](topics/distributed_locking_lld.py) |
| **11** | **P1** | **Service Discovery** | Service registry, heartbeats, self-preservation, AP vs CP, delta sync & long-poll watches | [Service_Discovery_Interview_Guide.md](topics/Service_Discovery_Interview_Guide.md) | [service_discovery_lld.py](topics/service_discovery_lld.py) |
| **12** | **P1** | **Distributed Configuration System** | Versioning, CAS updates, hierarchical overrides, canary rollouts, RCU client SDK | [Distributed_Configuration_System_Interview_Guide.md](topics/Distributed_Configuration_System_Interview_Guide.md) | [distributed_configuration_lld.py](topics/distributed_configuration_lld.py) |
| **13** | **P1** | **Distributed Database** | Raft/Paxos consensus, sharding, MVCC, distributed transactions (2PC / Spanner-style) | [Distributed_Database_Interview_Guide.md](topics/Distributed_Database_Interview_Guide.md) | [distributed_database_lld.py](topics/distributed_database_lld.py) |
| **14** | **P1** | **Distributed File System** | GFS/HDFS architecture, master metadata + WAL, chunkserver daisy-chain writes, CRC32 & healing | [Distributed_File_System_Interview_Guide.md](topics/Distributed_File_System_Interview_Guide.md) | [distributed_file_system_lld.py](topics/distributed_file_system_lld.py) |

> **Note on `#8` and `#9`:** Both files cover a Dynamo/Cassandra-style Distributed Key-Value Store from slightly different interview angles and include distinct Python implementations. Study `#8` first, then review `#9` to reinforce quorum edge cases and alternative class modeling.

---

### Phase 3: Asynchronous Messaging, Event Delivery & Scheduling

Master decoupling, fan-out, retries, backpressure, and distributed execution.

| Order | Priority | Topic | Key Concepts & Patterns | Interview Guide | Runnable Code |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **15** | **P0** | **Distributed Message Queue** | Kafka-style append-only log, partitions, consumer groups, offset commits, delivery semantics | [Distributed_Message_Queue_Interview_Guide.md](topics/Distributed_Message_Queue_Interview_Guide.md) | [distributed_message_queue_lld.py](topics/distributed_message_queue_lld.py) |
| **16** | **P0** | **Publish-Subscribe System** | Topics, subscriptions, fan-out, content filtering, slow-consumer isolation, DLQ | [Publish_Subscribe_System_Interview_Guide.md](topics/Publish_Subscribe_System_Interview_Guide.md) | [publish_subscribe_system_lld.py](topics/publish_subscribe_system_lld.py) |
| **17** | **P1** | **Webhook Delivery System** | Per-endpoint virtual queues, HoL blocking defense, exp backoff + jitter, HMAC signing, SSRF | [Webhook_Delivery_System_Interview_Guide.md](topics/Webhook_Delivery_System_Interview_Guide.md) | [webhook_delivery_system_lld.py](topics/webhook_delivery_system_lld.py) |
| **18** | **P0** | **Distributed Job Scheduler** | Cron/one-shot timing, sharded workers, lease heartbeats, idempotent execution, DAG retries | [Distributed_Job_Scheduler_Interview_Guide.md](topics/Distributed_Job_Scheduler_Interview_Guide.md) | [distributed_job_scheduler_lld.py](topics/distributed_job_scheduler_lld.py) |

---

### Phase 4: Search, Geospatial, Real-Time & E-Commerce Product Systems

Apply distributed building blocks to classic product & high-concurrency problems.

| Order | Priority | Topic | Key Concepts & Patterns | Interview Guide | Runnable Code |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **19** | **P0** | **Search Autocomplete (Typeahead)** | Trie + top-K precomputation, prefix caching, streaming aggregation, shard partitioning | [Search_Autocomplete_Interview_Guide.md](topics/Search_Autocomplete_Interview_Guide.md) | [search_autocomplete_lld.py](topics/search_autocomplete_lld.py) |
| **20** | **P1** | **Google Search** | Distributed crawler, inverted index, TF-IDF/BM25 ranking, PageRank, scatter-gather query | [Google_Search_Interview_Guide.md](topics/Google_Search_Interview_Guide.md) | [google_search_lld.py](topics/google_search_lld.py) |
| **21** | **P0** | **Uber / Ola (Ride-Hailing)** | H3 hex-grid / geospatial index, ETA ranking, exclusive driver lock (15s TTL), surge pricing | [Uber_Ola_Interview_Guide.md](topics/Uber_Ola_Interview_Guide.md) | [uber_ola_lld.py](topics/uber_ola_lld.py) |
| **22** | **P0** | **BookMyShow / Ticketmaster** | Atomic multi-seat hold, TTL expiry, contiguous seat finder, anti-hoarding, virtual queue | [BookMyShow_Ticketmaster_Interview_Guide.md](topics/BookMyShow_Ticketmaster_Interview_Guide.md) | [bookmyshow_ticketmaster_lld.py](topics/bookmyshow_ticketmaster_lld.py) |
| **23** | **P1** | **Inventory Management System** | Stock reservation, oversell prevention, optimistic vs pessimistic locking, warehouse allocation | [Inventory_Management_System_Interview_Guide.md](topics/Inventory_Management_System_Interview_Guide.md) | [inventory_management_system_lld.py](topics/inventory_management_system_lld.py) |
| **24** | **P1** | **Flash Sale System** | Extreme spike absorption, Redis Lua atomic decrement, request queueing, zero overselling | [Flash_Sale_System_Interview_Guide.md](topics/Flash_Sale_System_Interview_Guide.md) | [flash_sale_system_lld.py](topics/flash_sale_system_lld.py) |
| **25** | **P1** | **Amazon E-Commerce** | Catalog + search + Buy Box, guest-to-user cart merge, price-drift check, saga checkout | [Amazon_Ecommerce_Interview_Guide.md](topics/Amazon_Ecommerce_Interview_Guide.md) | [amazon_ecommerce_lld.py](topics/amazon_ecommerce_lld.py) |
| **26** | **P1** | **Order Management System** | Order state machine, orchestration/choreography Saga, transactional outbox, fulfillment | [Order_Management_System_Interview_Guide.md](topics/Order_Management_System_Interview_Guide.md) | [order_management_system_lld.py](topics/order_management_system_lld.py) |
| **27** | **P1** | **Real-Time Stock Price System** | Market feed normalization, WebSocket gateway fan-out, conflating queues, OHLC candles | [Real_Time_Stock_Price_System_Interview_Guide.md](topics/Real_Time_Stock_Price_System_Interview_Guide.md) | [real_time_stock_price_system_lld.py](topics/real_time_stock_price_system_lld.py) |

---

### Phase 5: FinTech, Payments & High-Consistency Ledgers

Ordered so foundational accounting invariants (`#28`–`#30`) precede payment flows (`#31`–`#34`), risk/reconciliation (`#35`–`#37`), and ultra-low-latency trading (`#38`).

| Order | Priority | Topic | Key Concepts & Patterns | Interview Guide | Runnable Code |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **28** | **P0** | **Financial Ledger** | Double-entry bookkeeping, append-only immutability, hot-account sub-account partitioning | [Financial_Ledger_Interview_Guide.md](topics/Financial_Ledger_Interview_Guide.md) | [financial_ledger_lld.py](topics/financial_ledger_lld.py) |
| **29** | **P1** | **Money Transfer System** | ACID transfers, canonical lock ordering, idempotency, distributed saga compensation | [Money_Transfer_System_Interview_Guide.md](topics/Money_Transfer_System_Interview_Guide.md) | [money_transfer_system_lld.py](topics/money_transfer_system_lld.py) |
| **30** | **P1** | **Banking Transaction System** | Core banking state machine, serializable/pessimistic isolation, ledger settlement | [Banking_Transaction_System_Interview_Guide.md](topics/Banking_Transaction_System_Interview_Guide.md) | [banking_transaction_system_lld.py](topics/banking_transaction_system_lld.py) |
| **31** | **P1** | **Digital Wallet** | Balance holds/captures, top-up & P2P transfers, idempotency, double-spend prevention | [Digital_Wallet_Interview_Guide.md](topics/Digital_Wallet_Interview_Guide.md) | [digital_wallet_lld.py](topics/digital_wallet_lld.py) |
| **32** | **P0** | **Payment Gateway** | Stripe-style PSP routing, idempotency keys, payment intent state machine, async webhooks | [Payment_Gateway_Interview_Guide.md](topics/Payment_Gateway_Interview_Guide.md) | [payment_gateway_lld.py](topics/payment_gateway_lld.py) |
| **33** | **P1** | **UPI Payment System** | VPA resolution, NPCI central switch, multi-bank async callbacks, hot merchant accounts | [UPI_Payment_System_Interview_Guide.md](topics/UPI_Payment_System_Interview_Guide.md) | [upi_payment_system_lld.py](topics/upi_payment_system_lld.py) |
| **34** | **P2** | **Recurring Payment System** | Subscription lifecycle, sharded timer wheel, invoicing, dunning retry schedules | [Recurring_Payment_System_Interview_Guide.md](topics/Recurring_Payment_System_Interview_Guide.md) | [recurring_payment_system_lld.py](topics/recurring_payment_system_lld.py) |
| **35** | **P1** | **Real-Time Fraud Detection** | Sliding-window aggregations, online feature store, active/shadow rules, ML fallback | [Real_Time_Fraud_Detection_Interview_Guide.md](topics/Real_Time_Fraud_Detection_Interview_Guide.md) | [real_time_fraud_detection_lld.py](topics/real_time_fraud_detection_lld.py) |
| **36** | **P2** | **Payment Reconciliation System** | 3-way matching (PSP / Ledger / Bank), settlement ingestion, break detection & resolution | [Payment_Reconciliation_System_Interview_Guide.md](topics/Payment_Reconciliation_System_Interview_Guide.md) | [payment_reconciliation_system_lld.py](topics/payment_reconciliation_system_lld.py) |
| **37** | **P2** | **Financial Audit Trail** | Tamper-evident hash chains, Merkle inclusion proofs, WORM storage, GDPR crypto-shredding | [Financial_Audit_Trail_Interview_Guide.md](topics/Financial_Audit_Trail_Interview_Guide.md) | [financial_audit_trail_lld.py](topics/financial_audit_trail_lld.py) |
| **38** | **P2** | **Stock Exchange** | Limit Order Book (price-time priority), single-threaded ring buffer sequencer, WAL | [Stock_Exchange_Interview_Guide.md](topics/Stock_Exchange_Interview_Guide.md) | [stock_exchange_lld.py](topics/stock_exchange_lld.py) |

---

### Phase 6: Developer Platforms, Multi-Region & Modern AI Systems

Senior+ architecture patterns: multi-region DR, execution sandboxing, control planes, RAG, and LLM streaming.

| Order | Priority | Topic | Key Concepts & Patterns | Interview Guide | Runnable Code |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **39** | **P1** | **Global Multi-Region Application** | Active-active vs active-passive, GeoDNS, RPO/RTO, CRDT/LWW conflict handling, DR failover | [Global_Multi_Region_Application_Interview_Guide.md](topics/Global_Multi_Region_Application_Interview_Guide.md) | [global_multi_region_application_lld.py](topics/global_multi_region_application_lld.py) |
| **40** | **P1** | **Online Coding Platform (LeetCode)** | Sandboxed containers (`cgroups`/`seccomp`), worker job queues, test-case verdict streaming | [Online_Coding_Platform_Interview_Guide.md](topics/Online_Coding_Platform_Interview_Guide.md) | [online_coding_platform_lld.py](topics/online_coding_platform_lld.py) |
| **41** | **P2** | **CI/CD Platform** | Pipeline DAG orchestration, ephemeral runner scheduling, artifact cache, canary deploys | [CICD_Platform_Interview_Guide.md](topics/CICD_Platform_Interview_Guide.md) | [cicd_platform_lld.py](topics/cicd_platform_lld.py) |
| **42** | **P2** | **Container Orchestration Platform** | Desired-vs-actual reconciliation loop, bin-packing scheduler, liveness/readiness probes | [Container_Orchestration_Platform_Interview_Guide.md](topics/Container_Orchestration_Platform_Interview_Guide.md) | [container_orchestration_platform_lld.py](topics/container_orchestration_platform_lld.py) |
| **43** | **P1** | **RAG Document Search Platform** | Semantic chunking, embeddings, HNSW + BM25 hybrid retrieval, re-ranking, ACL enforcement | [RAG_Document_Search_Platform_Interview_Guide.md](topics/RAG_Document_Search_Platform_Interview_Guide.md) | [rag_document_search_platform_lld.py](topics/rag_document_search_platform_lld.py) |
| **44** | **P1** | **AI Chatbot Backend** | SSE token streaming, abort cancellation, multi-model routing, semantic cache, token budget | [AI_Chatbot_Backend_Interview_Guide.md](topics/AI_Chatbot_Backend_Interview_Guide.md) | [ai_chatbot_backend_lld.py](topics/ai_chatbot_backend_lld.py) |

---

### Phase 7: Java Low-Level Design (LLD) & Machine Coding (`#76`–`#100`)

The complete 25-problem Java LLD suite lives in [`topics/lld/`](topics/lld/) (see [`topics/lld/README.md`](topics/lld/README.md) for the batch compilation command). Below is the **recommended study order** grouped by skill tier rather than raw ID number.

#### Tier A — Classic OOP, State & Strategy Foundations (Study First)

| Study Order | Problem # | Priority | Topic | Key Patterns & Focus | Guide | Java Code |
| :---: | :---: | :---: | :--- | :--- | :--- | :--- |
| **45** | `#76` | **P1** | **Parking Lot** | OOP modeling, Strategy, Factory, thread-safe spot allocation | [ParkingLot_Interview_Guide.md](topics/lld/76_parking_lot/ParkingLot_Interview_Guide.md) | [ParkingLotSystem.java](topics/lld/76_parking_lot/ParkingLotSystem.java) |
| **46** | `#78` | **P1** | **Vending Machine** | State pattern, change-making inventory, locking | [VendingMachine_Interview_Guide.md](topics/lld/78_vending_machine/VendingMachine_Interview_Guide.md) | [VendingMachineDemo.java](topics/lld/78_vending_machine/VendingMachineDemo.java) |
| **47** | `#79` | **P1** | **ATM System** | State pattern, Chain of Responsibility (cash dispensing), transactions | [ATM_Interview_Guide.md](topics/lld/79_atm/ATM_Interview_Guide.md) | [ATMSystem.java](topics/lld/79_atm/ATMSystem.java) |
| **48** | `#77` | **P1** | **Elevator System** | State pattern, SCAN/LOOK scheduling, concurrent requests | [ElevatorSystem_Interview_Guide.md](topics/lld/77_elevator_system/ElevatorSystem_Interview_Guide.md) | [ElevatorSystemDemo.java](topics/lld/77_elevator_system/ElevatorSystemDemo.java) |
| **49** | `#88` | **P1** | **Shopping Cart** | Pricing engine, Strategy, composable discount chains | [ShoppingCart_Interview_Guide.md](topics/lld/88_shopping_cart/ShoppingCart_Interview_Guide.md) | [ShoppingCartSystem.java](topics/lld/88_shopping_cart/ShoppingCartSystem.java) |
| **50** | `#87` | **P1** | **Splitwise** | Expense splitting strategies, balance sheet, debt simplification | [Splitwise_Interview_Guide.md](topics/lld/87_splitwise/Splitwise_Interview_Guide.md) | [SplitwiseSystem.java](topics/lld/87_splitwise/SplitwiseSystem.java) |
| **51** | `#94` | **P2** | **Tic-Tac-Toe** | $O(1)$ win detection, Bot strategy, undo stack | [TicTacToe_Interview_Guide.md](topics/lld/94_tic_tac_toe/TicTacToe_Interview_Guide.md) | [TicTacToeGame.java](topics/lld/94_tic_tac_toe/TicTacToeGame.java) |
| **52** | `#93` | **P2** | **Snake and Ladder** | Dice/Win/Turn strategies, board entity extensibility | [SnakeAndLadder_Interview_Guide.md](topics/lld/93_snake_and_ladder/SnakeAndLadder_Interview_Guide.md) | [SnakeAndLadderGame.java](topics/lld/93_snake_and_ladder/SnakeAndLadderGame.java) |
| **53** | `#92` | **P2** | **Chess Game** | Piece OOP hierarchy, move validation, check/checkmate | [ChessGame_Interview_Guide.md](topics/lld/92_chess_game/ChessGame_Interview_Guide.md) | [ChessGameSystem.java](topics/lld/92_chess_game/ChessGameSystem.java) |

#### Tier B — Concurrency, Caching & Core Systems LLD (High-Frequency)

| Study Order | Problem # | Priority | Topic | Key Patterns & Focus | Guide | Java Code |
| :---: | :---: | :---: | :--- | :--- | :--- | :--- |
| **54** | `#80` | **P1** | **LRU / LFU Cache** | `HashMap` + doubly linked list, frequency buckets, lock striping | [LRULFUCache_Interview_Guide.md](topics/lld/80_lru_lfu_cache/LRULFUCache_Interview_Guide.md) | [CacheSystem.java](topics/lld/80_lru_lfu_cache/CacheSystem.java) |
| **55** | `#83` | **P1** | **Rate Limiter** | Token bucket, sliding window, thread-safe per-client limits | [RateLimiter_Interview_Guide.md](topics/lld/83_rate_limiter/RateLimiter_Interview_Guide.md) | [RateLimiterSystem.java](topics/lld/83_rate_limiter/RateLimiterSystem.java) |
| **56** | `#84` | **P1** | **Thread Pool Executor** | Bounded blocking queue, `Condition` signaling, rejection policies | [ThreadPoolExecutor_Interview_Guide.md](topics/lld/84_thread_pool_executor/ThreadPoolExecutor_Interview_Guide.md) | [CustomThreadPoolExecutor.java](topics/lld/84_thread_pool_executor/CustomThreadPoolExecutor.java) |
| **57** | `#85` | **P1** | **Task Scheduler** | `PriorityQueue`, `Condition` timed wakeup, fixed-rate vs fixed-delay | [TaskScheduler_Interview_Guide.md](topics/lld/85_task_scheduler/TaskScheduler_Interview_Guide.md) | [TaskSchedulerSystem.java](topics/lld/85_task_scheduler/TaskSchedulerSystem.java) |
| **58** | `#98` | **P1** | **Database Connection Pool** | Object pool, `AutoCloseable` proxy, `Condition` wait/timeout | [DatabaseConnectionPool_Interview_Guide.md](topics/lld/98_database_connection_pool/DatabaseConnectionPool_Interview_Guide.md) | [DatabaseConnectionPool.java](topics/lld/98_database_connection_pool/DatabaseConnectionPool.java) |
| **59** | `#96` | **P1** | **Pub-Sub Framework** | Observer, broker isolation, per-subscriber async delivery | [PubSubFramework_Interview_Guide.md](topics/lld/96_pub_sub_framework/PubSubFramework_Interview_Guide.md) | [PubSubFramework.java](topics/lld/96_pub_sub_framework/PubSubFramework.java) |
| **60** | `#97` | **P1** | **In-Memory Database** | Secondary indexing, transactions, optimistic locking | [InMemoryDatabase_Interview_Guide.md](topics/lld/97_in_memory_database/InMemoryDatabase_Interview_Guide.md) | [InMemoryDatabase.java](topics/lld/97_in_memory_database/InMemoryDatabase.java) |
| **61** | `#95` | **P2** | **In-Memory File System** | Composite pattern, Specification search, `ReadWriteLock` | [FileSystem_Interview_Guide.md](topics/lld/95_file_system/FileSystem_Interview_Guide.md) | [InMemoryFileSystem.java](topics/lld/95_file_system/InMemoryFileSystem.java) |

#### Tier C — Extensible Frameworks, Booking & Business Workflows

| Study Order | Problem # | Priority | Topic | Key Patterns & Focus | Guide | Java Code |
| :---: | :---: | :---: | :--- | :--- | :--- | :--- |
| **62** | `#81` | **P1** | **Logging Framework** | Chain of Responsibility, Observer/Appenders, async log queue | [LoggingFramework_Interview_Guide.md](topics/lld/81_logging_framework/LoggingFramework_Interview_Guide.md) | [LoggingFramework.java](topics/lld/81_logging_framework/LoggingFramework.java) |
| **63** | `#82` | **P1** | **Notification Framework** | Observer, Strategy, Factory, retry & DLQ handling | [NotificationFramework_Interview_Guide.md](topics/lld/82_notification_framework/NotificationFramework_Interview_Guide.md) | [NotificationFramework.java](topics/lld/82_notification_framework/NotificationFramework.java) |
| **64** | `#86` | **P1** | **Movie Ticket Booking** | TTL seat hold, canonical lock ordering, show/seat modeling | [MovieTicketBooking_Interview_Guide.md](topics/lld/86_movie_ticket_booking/MovieTicketBooking_Interview_Guide.md) | [MovieTicketBookingSystem.java](topics/lld/86_movie_ticket_booking/MovieTicketBookingSystem.java) |
| **65** | `#91` | **P2** | **Hotel Reservation System** | Interval overlap queries, room locking, pricing Decorator | [HotelReservation_Interview_Guide.md](topics/lld/91_hotel_reservation/HotelReservation_Interview_Guide.md) | [HotelReservationSystem.java](topics/lld/91_hotel_reservation/HotelReservationSystem.java) |
| **66** | `#90` | **P2** | **Library Management System** | Entity relationships, catalog indexing, waitlist Observer | [LibraryManagement_Interview_Guide.md](topics/lld/90_library_management/LibraryManagement_Interview_Guide.md) | [LibraryManagementSystem.java](topics/lld/90_library_management/LibraryManagementSystem.java) |
| **67** | `#89` | **P1** | **Payment Processing Framework** | Factory, Strategy, State, idempotent transaction guard | [PaymentProcessing_Interview_Guide.md](topics/lld/89_payment_processing/PaymentProcessing_Interview_Guide.md) | [PaymentProcessingFramework.java](topics/lld/89_payment_processing/PaymentProcessingFramework.java) |
| **68** | `#99` | **P1** | **Order Processing System** | State, Strategy, Observer, Saga compensation | [OrderProcessing_Interview_Guide.md](topics/lld/99_order_processing/OrderProcessing_Interview_Guide.md) | [OrderProcessingSystem.java](topics/lld/99_order_processing/OrderProcessingSystem.java) |
| **69** | `#100` | **P2** | **Rule Engine** | Specification combinators, Strategy, priority registry | [RuleEngine_Interview_Guide.md](topics/lld/100_rule_engine/RuleEngine_Interview_Guide.md) | [RuleEngineFramework.java](topics/lld/100_rule_engine/RuleEngineFramework.java) |

---

## Alphabetical Quick-Lookup Index

Jump directly to any topic by name.

<details>
<summary><strong>Click to expand A–Z Index of all 44 HLD + Python LLD files &amp; 25 Java LLD files</strong></summary>

### HLD + Python LLD Guides (A–Z)

| Topic | Phase / Order | Priority | Guide | Code |
| :--- | :---: | :---: | :--- | :--- |
| AI Chatbot Backend | Phase 6 (`#44`) | P1 | [AI_Chatbot_Backend_Interview_Guide.md](topics/AI_Chatbot_Backend_Interview_Guide.md) | [ai_chatbot_backend_lld.py](topics/ai_chatbot_backend_lld.py) |
| Amazon E-Commerce | Phase 4 (`#25`) | P1 | [Amazon_Ecommerce_Interview_Guide.md](topics/Amazon_Ecommerce_Interview_Guide.md) | [amazon_ecommerce_lld.py](topics/amazon_ecommerce_lld.py) |
| API Gateway | Phase 1 (`#5`) | P0 | [API_Gateway_Interview_Guide.md](topics/API_Gateway_Interview_Guide.md) | [api_gateway_lld.py](topics/api_gateway_lld.py) |
| Banking Transaction System | Phase 5 (`#30`) | P1 | [Banking_Transaction_System_Interview_Guide.md](topics/Banking_Transaction_System_Interview_Guide.md) | [banking_transaction_system_lld.py](topics/banking_transaction_system_lld.py) |
| BookMyShow / Ticketmaster | Phase 4 (`#22`) | P0 | [BookMyShow_Ticketmaster_Interview_Guide.md](topics/BookMyShow_Ticketmaster_Interview_Guide.md) | [bookmyshow_ticketmaster_lld.py](topics/bookmyshow_ticketmaster_lld.py) |
| Centralized Auth System | Phase 1 (`#6`) | P1 | [Centralized_Auth_System_Interview_Guide.md](topics/Centralized_Auth_System_Interview_Guide.md) | [centralized_auth_system_lld.py](topics/centralized_auth_system_lld.py) |
| CI/CD Platform | Phase 6 (`#41`) | P2 | [CICD_Platform_Interview_Guide.md](topics/CICD_Platform_Interview_Guide.md) | [cicd_platform_lld.py](topics/cicd_platform_lld.py) |
| Container Orchestration Platform | Phase 6 (`#42`) | P2 | [Container_Orchestration_Platform_Interview_Guide.md](topics/Container_Orchestration_Platform_Interview_Guide.md) | [container_orchestration_platform_lld.py](topics/container_orchestration_platform_lld.py) |
| Digital Wallet | Phase 5 (`#31`) | P1 | [Digital_Wallet_Interview_Guide.md](topics/Digital_Wallet_Interview_Guide.md) | [digital_wallet_lld.py](topics/digital_wallet_lld.py) |
| Distributed Cache | Phase 1 (`#7`) | P0 | [Distributed_Cache_Interview_Guide.md](topics/Distributed_Cache_Interview_Guide.md) | [distributed_cache_lld.py](topics/distributed_cache_lld.py) |
| Distributed Configuration System | Phase 2 (`#12`) | P1 | [Distributed_Configuration_System_Interview_Guide.md](topics/Distributed_Configuration_System_Interview_Guide.md) | [distributed_configuration_lld.py](topics/distributed_configuration_lld.py) |
| Distributed Database | Phase 2 (`#13`) | P1 | [Distributed_Database_Interview_Guide.md](topics/Distributed_Database_Interview_Guide.md) | [distributed_database_lld.py](topics/distributed_database_lld.py) |
| Distributed File System | Phase 2 (`#14`) | P1 | [Distributed_File_System_Interview_Guide.md](topics/Distributed_File_System_Interview_Guide.md) | [distributed_file_system_lld.py](topics/distributed_file_system_lld.py) |
| Distributed ID Generator | Phase 1 (`#2`) | P0 | [Distributed_ID_Generator_Interview_Guide.md](topics/Distributed_ID_Generator_Interview_Guide.md) | [distributed_id_generator_lld.py](topics/distributed_id_generator_lld.py) |
| Distributed Job Scheduler | Phase 3 (`#18`) | P0 | [Distributed_Job_Scheduler_Interview_Guide.md](topics/Distributed_Job_Scheduler_Interview_Guide.md) | [distributed_job_scheduler_lld.py](topics/distributed_job_scheduler_lld.py) |
| Distributed Key-Value Store | Phase 2 (`#8`) | P0 | [Distributed_Key_Value_Store_Interview_Guide.md](topics/Distributed_Key_Value_Store_Interview_Guide.md) | [distributed_key_value_store_lld.py](topics/distributed_key_value_store_lld.py) |
| Distributed KV Store (Alt) | Phase 2 (`#9`) | P1 | [Distributed_KV_Store_Interview_Guide.md](topics/Distributed_KV_Store_Interview_Guide.md) | [distributed_kv_store_lld.py](topics/distributed_kv_store_lld.py) |
| Distributed Locking System | Phase 2 (`#10`) | P0 | [Distributed_Locking_System_Interview_Guide.md](topics/Distributed_Locking_System_Interview_Guide.md) | [distributed_locking_lld.py](topics/distributed_locking_lld.py) |
| Distributed Message Queue | Phase 3 (`#15`) | P0 | [Distributed_Message_Queue_Interview_Guide.md](topics/Distributed_Message_Queue_Interview_Guide.md) | [distributed_message_queue_lld.py](topics/distributed_message_queue_lld.py) |
| Distributed Rate Limiter | Phase 1 (`#3`) | P0 | [Distributed_Rate_Limiter_Interview_Guide.md](topics/Distributed_Rate_Limiter_Interview_Guide.md) | [distributed_rate_limiter_lld.py](topics/distributed_rate_limiter_lld.py) |
| Financial Audit Trail | Phase 5 (`#37`) | P2 | [Financial_Audit_Trail_Interview_Guide.md](topics/Financial_Audit_Trail_Interview_Guide.md) | [financial_audit_trail_lld.py](topics/financial_audit_trail_lld.py) |
| Financial Ledger | Phase 5 (`#28`) | P0 | [Financial_Ledger_Interview_Guide.md](topics/Financial_Ledger_Interview_Guide.md) | [financial_ledger_lld.py](topics/financial_ledger_lld.py) |
| Flash Sale System | Phase 4 (`#24`) | P1 | [Flash_Sale_System_Interview_Guide.md](topics/Flash_Sale_System_Interview_Guide.md) | [flash_sale_system_lld.py](topics/flash_sale_system_lld.py) |
| Global Multi-Region Application | Phase 6 (`#39`) | P1 | [Global_Multi_Region_Application_Interview_Guide.md](topics/Global_Multi_Region_Application_Interview_Guide.md) | [global_multi_region_application_lld.py](topics/global_multi_region_application_lld.py) |
| Google Search | Phase 4 (`#20`) | P1 | [Google_Search_Interview_Guide.md](topics/Google_Search_Interview_Guide.md) | [google_search_lld.py](topics/google_search_lld.py) |
| Inventory Management System | Phase 4 (`#23`) | P1 | [Inventory_Management_System_Interview_Guide.md](topics/Inventory_Management_System_Interview_Guide.md) | [inventory_management_system_lld.py](topics/inventory_management_system_lld.py) |
| Load Balancer | Phase 1 (`#4`) | P0 | [Load_Balancer_Interview_Guide.md](topics/Load_Balancer_Interview_Guide.md) | [load_balancer_lld.py](topics/load_balancer_lld.py) |
| Money Transfer System | Phase 5 (`#29`) | P1 | [Money_Transfer_System_Interview_Guide.md](topics/Money_Transfer_System_Interview_Guide.md) | [money_transfer_system_lld.py](topics/money_transfer_system_lld.py) |
| Online Coding Platform | Phase 6 (`#40`) | P1 | [Online_Coding_Platform_Interview_Guide.md](topics/Online_Coding_Platform_Interview_Guide.md) | [online_coding_platform_lld.py](topics/online_coding_platform_lld.py) |
| Order Management System | Phase 4 (`#26`) | P1 | [Order_Management_System_Interview_Guide.md](topics/Order_Management_System_Interview_Guide.md) | [order_management_system_lld.py](topics/order_management_system_lld.py) |
| Payment Gateway | Phase 5 (`#32`) | P0 | [Payment_Gateway_Interview_Guide.md](topics/Payment_Gateway_Interview_Guide.md) | [payment_gateway_lld.py](topics/payment_gateway_lld.py) |
| Payment Reconciliation System | Phase 5 (`#36`) | P2 | [Payment_Reconciliation_System_Interview_Guide.md](topics/Payment_Reconciliation_System_Interview_Guide.md) | [payment_reconciliation_system_lld.py](topics/payment_reconciliation_system_lld.py) |
| Publish-Subscribe System | Phase 3 (`#16`) | P0 | [Publish_Subscribe_System_Interview_Guide.md](topics/Publish_Subscribe_System_Interview_Guide.md) | [publish_subscribe_system_lld.py](topics/publish_subscribe_system_lld.py) |
| RAG Document Search Platform | Phase 6 (`#43`) | P1 | [RAG_Document_Search_Platform_Interview_Guide.md](topics/RAG_Document_Search_Platform_Interview_Guide.md) | [rag_document_search_platform_lld.py](topics/rag_document_search_platform_lld.py) |
| Real-Time Fraud Detection | Phase 5 (`#35`) | P1 | [Real_Time_Fraud_Detection_Interview_Guide.md](topics/Real_Time_Fraud_Detection_Interview_Guide.md) | [real_time_fraud_detection_lld.py](topics/real_time_fraud_detection_lld.py) |
| Real-Time Stock Price System | Phase 4 (`#27`) | P1 | [Real_Time_Stock_Price_System_Interview_Guide.md](topics/Real_Time_Stock_Price_System_Interview_Guide.md) | [real_time_stock_price_system_lld.py](topics/real_time_stock_price_system_lld.py) |
| Recurring Payment System | Phase 5 (`#34`) | P2 | [Recurring_Payment_System_Interview_Guide.md](topics/Recurring_Payment_System_Interview_Guide.md) | [recurring_payment_system_lld.py](topics/recurring_payment_system_lld.py) |
| Search Autocomplete | Phase 4 (`#19`) | P0 | [Search_Autocomplete_Interview_Guide.md](topics/Search_Autocomplete_Interview_Guide.md) | [search_autocomplete_lld.py](topics/search_autocomplete_lld.py) |
| Service Discovery | Phase 2 (`#11`) | P1 | [Service_Discovery_Interview_Guide.md](topics/Service_Discovery_Interview_Guide.md) | [service_discovery_lld.py](topics/service_discovery_lld.py) |
| Stock Exchange | Phase 5 (`#38`) | P2 | [Stock_Exchange_Interview_Guide.md](topics/Stock_Exchange_Interview_Guide.md) | [stock_exchange_lld.py](topics/stock_exchange_lld.py) |
| Uber / Ola | Phase 4 (`#21`) | P0 | [Uber_Ola_Interview_Guide.md](topics/Uber_Ola_Interview_Guide.md) | [uber_ola_lld.py](topics/uber_ola_lld.py) |
| UPI Payment System | Phase 5 (`#33`) | P1 | [UPI_Payment_System_Interview_Guide.md](topics/UPI_Payment_System_Interview_Guide.md) | [upi_payment_system_lld.py](topics/upi_payment_system_lld.py) |
| URL Shortener | Phase 1 (`#1`) | P0 | [URL_Shortener_Interview_Guide.md](topics/URL_Shortener_Interview_Guide.md) | [url_shortener_lld.py](topics/url_shortener_lld.py) |
| Webhook Delivery System | Phase 3 (`#17`) | P1 | [Webhook_Delivery_System_Interview_Guide.md](topics/Webhook_Delivery_System_Interview_Guide.md) | [webhook_delivery_system_lld.py](topics/webhook_delivery_system_lld.py) |

### Java LLD Suite (`#76`–`#100`, Numeric Order)

| # | Priority | Topic | Guide | Java Code |
| :---: | :---: | :--- | :--- | :--- |
| 76 | P1 | Parking Lot | [ParkingLot_Interview_Guide.md](topics/lld/76_parking_lot/ParkingLot_Interview_Guide.md) | [ParkingLotSystem.java](topics/lld/76_parking_lot/ParkingLotSystem.java) |
| 77 | P1 | Elevator System | [ElevatorSystem_Interview_Guide.md](topics/lld/77_elevator_system/ElevatorSystem_Interview_Guide.md) | [ElevatorSystemDemo.java](topics/lld/77_elevator_system/ElevatorSystemDemo.java) |
| 78 | P1 | Vending Machine | [VendingMachine_Interview_Guide.md](topics/lld/78_vending_machine/VendingMachine_Interview_Guide.md) | [VendingMachineDemo.java](topics/lld/78_vending_machine/VendingMachineDemo.java) |
| 79 | P1 | ATM | [ATM_Interview_Guide.md](topics/lld/79_atm/ATM_Interview_Guide.md) | [ATMSystem.java](topics/lld/79_atm/ATMSystem.java) |
| 80 | P1 | LRU / LFU Cache | [LRULFUCache_Interview_Guide.md](topics/lld/80_lru_lfu_cache/LRULFUCache_Interview_Guide.md) | [CacheSystem.java](topics/lld/80_lru_lfu_cache/CacheSystem.java) |
| 81 | P1 | Logging Framework | [LoggingFramework_Interview_Guide.md](topics/lld/81_logging_framework/LoggingFramework_Interview_Guide.md) | [LoggingFramework.java](topics/lld/81_logging_framework/LoggingFramework.java) |
| 82 | P1 | Notification Framework | [NotificationFramework_Interview_Guide.md](topics/lld/82_notification_framework/NotificationFramework_Interview_Guide.md) | [NotificationFramework.java](topics/lld/82_notification_framework/NotificationFramework.java) |
| 83 | P1 | Rate Limiter | [RateLimiter_Interview_Guide.md](topics/lld/83_rate_limiter/RateLimiter_Interview_Guide.md) | [RateLimiterSystem.java](topics/lld/83_rate_limiter/RateLimiterSystem.java) |
| 84 | P1 | Thread Pool Executor | [ThreadPoolExecutor_Interview_Guide.md](topics/lld/84_thread_pool_executor/ThreadPoolExecutor_Interview_Guide.md) | [CustomThreadPoolExecutor.java](topics/lld/84_thread_pool_executor/CustomThreadPoolExecutor.java) |
| 85 | P1 | Task Scheduler | [TaskScheduler_Interview_Guide.md](topics/lld/85_task_scheduler/TaskScheduler_Interview_Guide.md) | [TaskSchedulerSystem.java](topics/lld/85_task_scheduler/TaskSchedulerSystem.java) |
| 86 | P1 | Movie Ticket Booking | [MovieTicketBooking_Interview_Guide.md](topics/lld/86_movie_ticket_booking/MovieTicketBooking_Interview_Guide.md) | [MovieTicketBookingSystem.java](topics/lld/86_movie_ticket_booking/MovieTicketBookingSystem.java) |
| 87 | P1 | Splitwise | [Splitwise_Interview_Guide.md](topics/lld/87_splitwise/Splitwise_Interview_Guide.md) | [SplitwiseSystem.java](topics/lld/87_splitwise/SplitwiseSystem.java) |
| 88 | P1 | Shopping Cart | [ShoppingCart_Interview_Guide.md](topics/lld/88_shopping_cart/ShoppingCart_Interview_Guide.md) | [ShoppingCartSystem.java](topics/lld/88_shopping_cart/ShoppingCartSystem.java) |
| 89 | P1 | Payment Processing | [PaymentProcessing_Interview_Guide.md](topics/lld/89_payment_processing/PaymentProcessing_Interview_Guide.md) | [PaymentProcessingFramework.java](topics/lld/89_payment_processing/PaymentProcessingFramework.java) |
| 90 | P2 | Library Management | [LibraryManagement_Interview_Guide.md](topics/lld/90_library_management/LibraryManagement_Interview_Guide.md) | [LibraryManagementSystem.java](topics/lld/90_library_management/LibraryManagementSystem.java) |
| 91 | P2 | Hotel Reservation | [HotelReservation_Interview_Guide.md](topics/lld/91_hotel_reservation/HotelReservation_Interview_Guide.md) | [HotelReservationSystem.java](topics/lld/91_hotel_reservation/HotelReservationSystem.java) |
| 92 | P2 | Chess Game | [ChessGame_Interview_Guide.md](topics/lld/92_chess_game/ChessGame_Interview_Guide.md) | [ChessGameSystem.java](topics/lld/92_chess_game/ChessGameSystem.java) |
| 93 | P2 | Snake and Ladder | [SnakeAndLadder_Interview_Guide.md](topics/lld/93_snake_and_ladder/SnakeAndLadder_Interview_Guide.md) | [SnakeAndLadderGame.java](topics/lld/93_snake_and_ladder/SnakeAndLadderGame.java) |
| 94 | P2 | Tic-Tac-Toe | [TicTacToe_Interview_Guide.md](topics/lld/94_tic_tac_toe/TicTacToe_Interview_Guide.md) | [TicTacToeGame.java](topics/lld/94_tic_tac_toe/TicTacToeGame.java) |
| 95 | P2 | File System | [FileSystem_Interview_Guide.md](topics/lld/95_file_system/FileSystem_Interview_Guide.md) | [InMemoryFileSystem.java](topics/lld/95_file_system/InMemoryFileSystem.java) |
| 96 | P1 | Pub-Sub Framework | [PubSubFramework_Interview_Guide.md](topics/lld/96_pub_sub_framework/PubSubFramework_Interview_Guide.md) | [PubSubFramework.java](topics/lld/96_pub_sub_framework/PubSubFramework.java) |
| 97 | P1 | In-Memory Database | [InMemoryDatabase_Interview_Guide.md](topics/lld/97_in_memory_database/InMemoryDatabase_Interview_Guide.md) | [InMemoryDatabase.java](topics/lld/97_in_memory_database/InMemoryDatabase.java) |
| 98 | P1 | Database Connection Pool | [DatabaseConnectionPool_Interview_Guide.md](topics/lld/98_database_connection_pool/DatabaseConnectionPool_Interview_Guide.md) | [DatabaseConnectionPool.java](topics/lld/98_database_connection_pool/DatabaseConnectionPool.java) |
| 99 | P1 | Order Processing | [OrderProcessing_Interview_Guide.md](topics/lld/99_order_processing/OrderProcessing_Interview_Guide.md) | [OrderProcessingSystem.java](topics/lld/99_order_processing/OrderProcessingSystem.java) |
| 100 | P2 | Rule Engine | [RuleEngine_Interview_Guide.md](topics/lld/100_rule_engine/RuleEngine_Interview_Guide.md) | [RuleEngineFramework.java](topics/lld/100_rule_engine/RuleEngineFramework.java) |

</details>
