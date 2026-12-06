# AI Chatbot Backend (Streaming, Model Routing & Caching) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for an **AI Chatbot Backend** end-to-end—covering **Low-Latency SSE Token Streaming & Cancellation**, **Multi-Model Routing & Provider Resilience**, **Exact + Semantic Prompt Caching**, **Token-Budget Context Memory**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** Multi-turn chat with streaming tokens, context memory, intelligent model routing, safety/PII guardrails, multi-layer prompt caching. **NFR:** TTFT `< 500 ms` (p95), smooth inter-token latency (`< 50 ms`), `99.95%+` availability via multi-provider fallback, strict cost/token metering. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `1M DAU`, `20M turns/day` (`~230 avg / ~920 peak QPS`), `1K in + 500 out` tokens/turn (`30B tokens/day`), `~9.2K` concurrent SSE connections, `25%` cache hit saving `$M/yr`, Redis + DB storage sizing. |
| **09–13 min** | **3. APIs, SSE Contracts & Policy** | `POST /v1/chat/turns` (`text/event-stream`), SSE frame schema (`token`, `meta`, `error`, `done`) with monotonic `id:` cursor, `ModelRoutingPolicy` config, `429`/`503` vs mid-stream `event: error`. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw end-to-end path: `Client -> Edge SSE Gateway -> Safety/PII Guardrail -> Exact & Semantic Cache -> Token-Budget Context Builder -> Intelligent Model Router -> Multi-LLM Providers`, plus async `Conversation Store`, `Summarizer`, and `Token Metering`. |
| **17–24 min** | **5. Deep Dive #1: Token Streaming & Backpressure** | **SSE vs WebSockets**, chunked streaming, **cancellation propagation (`AbortSignal`)** to halt GPU billing on client disconnect, slow-consumer backpressure, and **reconnect/resume stream cursor (`Last-Event-ID`)**. |
| **24–31 min** | **6. Deep Dive #2: Model Routing, Cascading & Resilience** | Complexity/intent classifier (`small` vs `frontier` model), cascading escalation, **per-provider RPM & TPM token-bucket limits**, **circuit breakers** + seamless provider fallback. |
| **31–36 min** | **7. Deep Dive #3: Multi-Layer Caching & Context Memory** | Exact prompt hash cache (L1/L2), **semantic vector cache** with cosine threshold (`>= 0.94`) & **tenant/safety isolation guard**, sliding-window + async **rolling summary** within `max_context_tokens`. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `StreamingOrchestrator`, `SafetyGuardrailFilter`, `TokenBudgetContextManager`, `MultiLayerPromptCache`, `IntelligentModelRouter` + `ProviderCircuitBreaker` + `CancellationToken`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Mid-stream provider crash recovery, semantic cache poisoning/cross-tenant leaks, golden signals (TTFT, ITL, TPOT, cache hit %, cost/turn), rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **Low-Latency Streaming Chat:** Accept multi-turn user messages and stream assistant tokens incrementally to Web/Mobile clients in real time, supporting early client cancellation ("Stop generating") and transient network reconnects.
2. **Context & Conversation Memory:** Maintain coherent multi-turn history across long conversations by assembling system prompt, rolling conversation summary, and recent turns within each model's `max_context_tokens` budget.
3. **Intelligent Model Routing & Multi-Provider Fallback:** Route simple queries to fast, cheap models (e.g., `8B` / `mini` tier) and complex reasoning/coding queries to frontier models, while failing over seamlessly across providers/regions on `429` or `5xx`.
4. **Multi-Layer Prompt Caching:** Serve identical or semantically equivalent cacheable queries directly from cache without paying LLM inference latency or token cost.
5. **Safety Guardrails & Token Metering:** Redact/detect PII and prompt-injection patterns on ingress/egress, enforce per-tenant token quotas, and record exact prompt + completion token usage per turn.

### Non-Functional Requirements (NFR)
1. **Fast Time-To-First-Token (TTFT):** **p95 < 500 ms** (excluding frontier reasoning think-time; `< 150 ms` on cache hit).
2. **Low Token Streaming Jitter:** Smooth **Inter-Token Latency (ITL) p95 < 50 ms** so UI text flows steadily without stalling or bursty micro-freezes.
3. **Multi-Provider Resilience (99.95%+ Availability):** Tolerate single LLM vendor outages, regional GPU capacity exhaustion, or `429` rate-limit storms via circuit breakers and provider fallback.
4. **Cost Control & Zero Wasted GPU Billing:** Immediately abort upstream LLM generation when a client disconnects or clicks Stop; maximize cache hits and small-model routing without degrading quality.
5. **Strict Tenant & Privacy Isolation:** Never leak cached responses or conversation state across tenants, authorization tiers, or safety policies.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a multi-tenant AI Chatbot Backend supporting real-time SSE token streaming with disconnect cancellation, complexity-based model routing with multi-provider fallback, two-tier exact/semantic caching, and bounded context memory—targeting ~1M DAU, <500ms p95 TTFT, and 99.95% availability. Does that match your priorities?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Traffic & Token Volume
- **Scale:** **1,000,000 DAU**, averaging **20 turns/user/day** $\rightarrow$ **20M turns/day**.
- **Average QPS:** $\frac{20 \times 10^6}{86{,}400} \approx \mathbf{231\text{ QPS}}$.
- **Peak QPS (4x diurnal spike):** **~925 QPS** (round to **~1,000 peak QPS**).
- **Token Volume per Turn:** Average **1,000 input tokens** (system prompt + summary + recent history + user prompt) + **500 output tokens** = **1,500 tokens/turn**.
  - Daily tokens: $20\text{M} \times 1{,}500 = \mathbf{30\text{B tokens/day}}$ (`20B` input + `10B` output).
  - Peak token throughput: $1{,}000\text{ QPS} \times 500\text{ out tokens} = \mathbf{500{,}000\text{ output tokens/sec}}$ (`~1M` input tokens/sec).

### Concurrent SSE Connections & Gateway Sizing
- Assume average stream duration $W = \mathbf{10\text{ seconds}}$ (`500` tokens at `50 tok/s`).
- **Active Concurrent SSE Streams (Little's Law):**
  $$L = \lambda \times W = 925\text{ req/s} \times 10\text{ s} \approx \mathbf{9{,}250\text{ concurrent open SSE streams}}$$
  *(Plus ~100K–250K idle keep-alive/reconnecting client sockets across Web/Mobile.)*
- An async non-blocking Edge Gateway node (`epoll`/`kqueue`, e.g., Go/Rust/Envoy) comfortably holds `50K` idle + `2K` active SSE streams $\rightarrow$ **~10–15 stateless Gateway pods** across 3 AZs (with 2x headroom).

### Cache Hit Cost Savings
- Suppose blended inference cost is **$1.50 / 1M input** and **$6.00 / 1M output** tokens:
  - Baseline daily cost (no routing/cache): $(20{,}000 \times \$1.50) + (10{,}000 \times \$6.00) = \mathbf{\$90{,}000/\text{day}}$ (**~$32.8M/year**).
  - If **25% cache hit rate** (10% exact + 15% semantic) eliminates LLM calls and **60% of remaining turns** route to a 10x cheaper small tier: total LLM spend drops by **~65–70%** (saving **~$22M/year**!).

### Redis & Database Sizing
1. **Redis (Hot Session Window + Exact Cache + Stream Resume Buffer):**
   - Active 24h conversations: `1M` sessions $\times$ `8 KB` (recent turns + rolling summary) $\approx$ **8 GB RAM**.
   - Exact prompt cache (`5M` hot entries $\times$ `2 KB`) $\approx$ **10 GB RAM**.
   - Short-lived SSE resume buffers (`60s` TTL $\times$ `1,000 QPS` $\times$ `3 KB`) $\approx$ **180 MB RAM**.
   - Total Redis Cluster: **~24–32 GB RAM** across 3–6 shards (with replicas).
2. **Semantic Cache (Vector Index — Qdrant / Milvus / Redis Vector):**
   - `10M` cached Q&A embeddings $\times$ `768 dims` $\times$ `4 B` (float32) $\approx$ **30 GB** vectors (+ `~20 GB` HNSW graph + payloads) $\approx$ **~50–64 GB RAM**.
3. **Conversation Store (Postgres / DynamoDB / Cassandra):**
   - `20M turns/day` $\times$ `3 KB` = **60 GB/day** $\rightarrow$ **~22 TB/year** (warm/cold tiered to S3/Parquet after 30–90 days).

---

## 3. APIs, SSE Contracts & Routing Policy (09–13 min)

### Chat Streaming Endpoint (`POST /v1/chat/turns`)
```http
POST /v1/chat/turns HTTP/1.1
Authorization: Bearer <JWT>
Accept: text/event-stream
Idempotency-Key: turn_9f8a21
Last-Event-ID: 0                  # Optional on reconnect to resume from seq_id

{
  "conversation_id": "conv_789",
  "message": "Explain why consistent hashing uses virtual nodes.",
  "stream": true,
  "routing_hint": "auto",         # auto | fast | reasoning
  "cache_policy": "default"       # default | bypass
}
```

### Server-Sent Events (SSE) Wire Format
```text
id: 1
event: meta
data: {"turn_id":"t_101","model":"small-fast-v2","cache_hit":false,"ttft_ms":142}

id: 2
event: token
data: {"seq":2,"delta":"Virtual "}

id: 3
event: token
data: {"seq":3,"delta":"nodes "}

id: 42
event: done
data: {"turn_id":"t_101","finish_reason":"stop","usage":{"prompt_tokens":412,"completion_tokens":188,"cost_usd":0.00024}}
```
- **Error semantics:**
  - *Before stream headers flush* (auth/quota/guardrail block): return standard HTTP `400`/`401`/`429`/`503`.
  - *After `200 text/event-stream` headers flush*: emit `event: error` (`{"code":"UPSTREAM_TIMEOUT","recoverable":true,"resume_from":41}`) and close cleanly—you can no longer change the HTTP status code!

### Model Routing Policy Schema
```yaml
tiers:
  fast:
    models:
      - { provider: "anthropic", model: "claude-haiku", rpm: 20000, tpm: 4000000, priority: 1 }
      - { provider: "openai",    model: "gpt-4o-mini",  rpm: 25000, tpm: 5000000, priority: 2 }
      - { provider: "vllm-self", model: "llama-3-8b",   rpm: 50000, tpm: 10000000, priority: 3 }
  frontier:
    models:
      - { provider: "openai",    model: "gpt-4o",       rpm: 10000, tpm: 2000000, priority: 1 }
      - { provider: "anthropic", model: "claude-sonnet",rpm: 10000, tpm: 2000000, priority: 2 }
routing_rules:
  max_fast_complexity_score: 0.45
  cascade_on_low_confidence: true
  circuit_breaker: { failure_threshold: 5, cooldown_sec: 30 }
```

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    Client(["Clients (Web / Mobile / SDK)"]) <-->|"HTTPS + SSE Stream\n(Abort / Last-Event-ID)"| Edge["Edge SSE/WS Gateway\n(AuthN, Rate Limit, Stream Cursor)"]

    Edge --> Guard["Safety & PII Guardrail Filter\n(PII Redaction + Prompt Injection Check)"]
    Guard --> Orch["Chat Streaming Orchestrator"]

    subgraph MemoryAndCache ["Context Memory & Multi-Layer Cache"]
        Ctx["Token-Budget Context Builder\n(System + Summary + Window)"]
        Cache["Exact (Redis) & Semantic (Vector) Cache\n(Tenant + Safety Scoped)"]
    end

    Orch <--> Ctx
    Orch <--> Cache

    Orch -->|"Cache Miss"| Router["Intelligent Model Router\n(Complexity Classifier + TPM/RPM + Circuit Breaker)"]

    subgraph Providers ["Multi-LLM Providers + Fallback"]
        P1["Provider A (Fast / Small Tier)"]
        P2["Provider B (Frontier Tier)"]
        P3["Self-Hosted vLLM Fallback"]
    end

    Router -->|"Primary Stream + AbortSignal"| P1
    Router -->|"Complex / Escalate"| P2
    Router -.->|"Circuit Open / 429 Fallback"| P3

    Orch -.->|"Ring Buffer / Stream Resume"| RedisStream[("Redis Stream Buffer\n(60s Replay Window)")]
    Orch -.->|"Async Events"| Kafka["Kafka / Event Bus"]
    Kafka --> Store[("Conversation Store\n(Postgres / DynamoDB)")]
    Kafka --> Summarizer["Async Rolling Summarizer\n(Background Compaction)"]
    Kafka --> Meter["Token Metering & Billing\n(Quotas + Cost Analytics)"]
```

### End-to-End Request Lifecycle
1. **Ingress & Auth:** Client opens `POST /v1/chat/turns` (`Accept: text/event-stream`). Edge Gateway authenticates JWT, checks tenant RPM/TPM quota, and binds the HTTP connection close signal to a `CancellationToken`.
2. **Safety & PII Guardrail:** Guardrail filter scans the user prompt for prompt-injection signatures and redacts/masks sensitive PII (`SSN`, API keys, emails/phones per policy) *before* caching, routing, or logging.
3. **Context Assembly:** `TokenBudgetContextBuilder` fetches recent turns + rolling summary from Redis (fallback DB) and trims/fits messages strictly inside `max_context_tokens - reserved_output_tokens`.
4. **Multi-Layer Cache Lookup:**
   - **L1/L2 Exact Cache:** Check `SHA-256(tenant_id + safety_tier + model_tier + canonical_prompt)`.
   - **L3 Semantic Cache:** Embed the standalone/contextualized query (only if safe & cache-eligible, i.e., non-personalized/stateless or strictly tenant-scoped), search vector index for cosine similarity $\ge 0.94$. On hit, replay tokens via the same SSE chunker (`TTFT < 80 ms`).
5. **Intelligent Routing & Streaming:** On cache miss, `ModelRouter` scores complexity, picks tier (`fast` vs `frontier`), checks provider TPM/RPM and circuit breaker health, and opens an upstream token stream with `AbortSignal`.
6. **Stream Relay + Async Persistence:** Each delta token is assigned a monotonic `seq_id`, buffered briefly in Redis (`60s` TTL for reconnect replay), and flushed to the client. On completion (or cancellation), `usage` is emitted asynchronously to Kafka for **Conversation Store**, **Rolling Summarizer**, and **Token Metering**.

---

## 5. Deep Dive #1: Low-Latency Token Streaming & Backpressure (17–24 min)

### 5.1 SSE (`text/event-stream`) vs. WebSockets
| Dimension | Server-Sent Events (SSE over HTTP/2) | WebSockets |
| :--- | :--- | :--- |
| **Direction** | Unidirectional server $\rightarrow$ client per HTTP POST | Full-duplex persistent TCP frame channel |
| **Infra Compatibility** | Works natively with L7 ALBs, CDNs, Envoy, HTTP/2 multiplexing | Requires stateful sticky upgrades, custom ping/pong heartbeats |
| **Reconnect Cursor** | Built-in `id:` + `Last-Event-ID` header semantics | Must build custom sequence ACK protocol |
| **When to Choose** | **Default choice (95% of chatbots)** — turn-based chat | Real-time **voice/audio duplex** (`barge-in`) or live collaborative canvas |

### 5.2 Preventing Wasted GPU Billing (`AbortSignal` Propagation)
- **The Problem:** A user closes their browser tab or clicks *"Stop Generating"* at token 30 of a 1,500-token response. Without cancellation propagation, the backend keeps reading from OpenAI/vLLM for 20 more seconds—burning expensive output tokens nobody reads!
- **The Solution:**
  1. Gateway detects TCP `FIN`/`RST`, HTTP/2 `RST_STREAM`, or an explicit `POST /v1/chat/turns/{id}/cancel` and trips `CancellationToken.cancel()`.
  2. Orchestrator immediately closes/aborts the upstream provider HTTP stream (`AbortSignal` / `stream.close()`), halting token generation at the GPU.
  3. **Accounting:** Meter and persist the partial assistant message (`finish_reason = "cancelled"`) with exact tokens streamed so far—never drop billing accuracy.

### 5.3 Slow Consumer Backpressure & Reconnect Resume Cursor
- **Slow Consumer Protection:** If a mobile client on 3G stops reading TCP buffers, never buffer unbounded tokens in Gateway RAM (`OOM` risk!). Use a **bounded per-stream ring buffer** (e.g., 64 chunks); if full, coalesce consecutive token deltas (`"a" + "b" -> "ab"`) or disconnect slow readers after a write deadline (`5s`).
- **Stream Resume (`Last-Event-ID`):**
  - Orchestrator pushes `(seq_id, delta)` into a short-lived **Redis List/Stream** (`stream:{turn_id}`, `TTL = 60s`) as tokens arrive, even while decoupling upstream generation slightly from flaky mobile sockets.
  - If Wi-Fi drops at `seq=41`, client reconnects with `Last-Event-ID: 41` $\rightarrow$ Gateway replays `42..N` from Redis and seamlessly attaches to the live stream without re-running the LLM!

---

## 6. Deep Dive #2: Model Routing, Cascading & Resilience (24–31 min)

### 6.1 Complexity Classifier & Cascading
```mermaid
flowchart LR
    Q["Sanitized Prompt + Context"] --> Clf["Fast Classifier (<15 ms)\n(Heuristics + Tiny BERT / DistilBERT)"]
    Clf -->|"Score < 0.45\n(FAQ, Rewrite, Chit-chat)"| Fast["Small / Fast Model\n(10x cheaper, 3x faster TTFT)"]
    Clf -->|"Score >= 0.45\n(Code, Multi-step Math, Tools)"| Frontier["Frontier Model"]
    Fast -->|"Low Logprob / Self-Eval Fail\n(Optional Pre-Flush Cascade)"| Frontier
```
- **Routing Signals:** Prompt length, presence of code blocks/JSON schemas, multi-hop reasoning keywords, tool-calling requirements, user tier (`free` vs `pro`), and a `< 15 ms` local ONNX classifier.
- **Cascading Guardrail:** You can only cascade *before* streaming tokens to the user (e.g., wait for first 10 tokens/confidence check or structured-output JSON validation). Once tokens start streaming to the client, **do not switch models mid-sentence**—finish or emit `event: error` + retry cleanly.

### 6.2 Per-Provider RPM/TPM Rate Limits & Circuit Breakers
- LLM providers enforce **two** simultaneous limits: **RPM (Requests/Min)** and **TPM (Tokens/Min)** (based on `estimated_input_tokens + max_tokens`).
- **Pre-Flight Token Admission:** Maintain distributed **Redis Token Buckets** for both `rpm:{provider}:{model}` and `tpm:{provider}:{model}`.
  - *Crucial detail:* Estimate input tokens *plus* expected output budget before sending; **reconcile/refund** unused completion tokens once `usage` arrives!
- **Circuit Breaker + Fallback Chain:**
  - Track rolling error rate (`429`, `500`, `503`, `TTFT > 2.5s`) per `(provider, model)`.
  - If consecutive failures $\ge 5$ or error rate $> 20\%$, trip **`OPEN`** for `30s`, immediately routing traffic to the next priority model in the tier (`Anthropic -> OpenAI -> Self-Hosted vLLM`), followed by **`HALF_OPEN`** single-probe recovery.

---

## 7. Deep Dive #3: Multi-Layer Caching & Context Memory (31–36 min)

### 7.1 Exact Cache vs. Semantic Cache (and Isolation Hazards!)
1. **Layer 1 — Exact Prompt Cache (`Redis`):**
   - Key: `SHA-256(tenant_id : safety_profile : model_tier : temperature_bucket : normalized_prompt)`.
   - Only cache deterministic/low-temperature requests (`temp <= 0.2`) and non-PII queries. Zero false positives!
2. **Layer 2 — Semantic Vector Cache (`Vector DB`):**
   - Embed the user query (using a fast `384/768-dim` embedding model, `< 15 ms`), query **with mandatory pre-filter** `tenant_id == X AND safety_profile == Y AND cacheable == true`.
   - Accept hit **only if** `cosine_similarity >= 0.94` (high threshold prevents wrong answers like *"reset Mac password"* matching *"reset Linux password"*).
   - **Never cache multi-turn pronoun queries blindly!** Queries like *"Explain step 2 again"* or *"Why?"* depend on prior turns—either skip semantic cache when `turn_count > 1` or first rewrite into a standalone query, and **never** share semantic cache across tenants unless explicitly marked global public FAQ!

### 7.2 Token-Budget Context Management & Rolling Summary
- **Invariant:** `system_tokens + summary_tokens + recent_turns_tokens + current_user_tokens + reserved_output_tokens <= model.max_context_tokens`.
- **Assembly Algorithm:**
  1. Reserve `system_prompt` (pinned, never evicted) + `current_user_message` + `reserved_output_tokens`.
  2. Include `rolling_summary` (compressed narrative of older turns).
  3. Pack recent turns **newest-to-oldest** until the remaining token budget is exhausted.
- **Async Background Summarizer:** Whenever evicted/older turns exceed a threshold (e.g., `> 1,500` tokens dropped from window), emit a background job to summarize `old_summary + evicted_turns -> new_summary` using a cheap `fast` model—**zero latency added to the user's hot path!**

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class StreamingOrchestrator {
        -SafetyGuardrailFilter guardrail
        -TokenBudgetContextManager contextMgr
        -MultiLayerPromptCache cache
        -IntelligentModelRouter router
        -UsageMeter meter
        +streamTurn(ChatRequest, CancellationToken) Iterator~StreamChunk~
    }
    class SafetyGuardrailFilter {
        +sanitizeAndCheck(text, tenantPolicy) GuardrailResult
    }
    class TokenBudgetContextManager {
        -Tokenizer tokenizer
        +buildContext(systemPrompt, summary, history, userMsg, maxTokens, reserveOut) ContextWindow
    }
    class MultiLayerPromptCache {
        -Dict exactStore
        -List~SemanticEntry~ vectorStore
        +lookup(tenantId, safetyTier, modelTier, prompt) CacheHit
        +put(tenantId, safetyTier, modelTier, prompt, response) void
    }
    class IntelligentModelRouter {
        -List~ProviderEndpoint~ endpoints
        -Dict~String, ProviderCircuitBreaker~ breakers
        +selectRoute(prompt, complexityHint, estTokens) ProviderEndpoint
        +streamWithFallback(context, route, cancelToken) Iterator~StreamChunk~
    }
    class ProviderCircuitBreaker {
        -State state
        -int failureCount
        +allowRequest() bool
        +recordSuccess() void
        +recordFailure() void
    }
    class CancellationToken {
        -bool cancelled
        +cancel() void
        +isCancelled() bool
    }

    StreamingOrchestrator --> SafetyGuardrailFilter
    StreamingOrchestrator --> TokenBudgetContextManager
    StreamingOrchestrator --> MultiLayerPromptCache
    StreamingOrchestrator --> IntelligentModelRouter
    StreamingOrchestrator --> CancellationToken
    IntelligentModelRouter --> ProviderCircuitBreaker
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Pipeline / Orchestrator Pattern (`StreamingOrchestrator`):** Separates cross-cutting concerns (guardrails, context budgeting, caching, routing, metering) into testable single-responsibility stages.
2. **Cooperative Cancellation (`CancellationToken`):** Propagates client disconnect cleanly into the generator loop so upstream GPU generation stops immediately while still persisting partial usage.
3. **Defense-in-Depth Cache Scoping:** Both exact keys and semantic vector filters include `(tenant_id, safety_tier)`—eliminating cross-tenant data leakage by construction.
4. **Circuit Breaker + Ordered Fallback:** Isolates unhealthy LLM providers (`OPEN -> HALF_OPEN -> CLOSED`) and fails over transparently before streaming begins.

*(See runnable reference implementation in [ai_chatbot_backend_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/ai_chatbot_backend_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Golden Signals:** Track **TTFT** (`p50/p95/p99`), **ITL / TPOT** (inter-token jitter), **Provider 429/5xx rates**, **Circuit Breaker state**, **Exact vs Semantic Cache Hit Ratio**, **Client Disconnect Cancellation Rate**, and **Cost per Turn ($)**.
- **Shadow / Canary Prompt & Router Testing:** Run new complexity classifiers or smaller models in **shadow mode** (`1–5%` traffic) and score outputs with an offline LLM-as-a-Judge before shifting live traffic.
- **Prefix Caching Synergy:** Keep `system_prompt` and tool definitions byte-identical at the start of every prompt so LLM providers (Anthropic/OpenAI/vLLM) give you **50–90% KV-cache prefix discounts** and faster TTFT!

### Top 10 Rapid-Fire Interview Follow-ups
1. **Why not just use a single frontier model for everything?**
   - Frontier models cost 10–30x more and have 2–4x higher TTFT. Routing 60–70% of simple turns to a fast tier cuts latency and saves tens of millions/year with negligible quality loss.
2. **What happens if a provider fails *mid-stream* after 40 tokens were already sent to the client?**
   - You cannot silently switch models mid-sentence without risking repetition or contradiction. Either emit `event: error` with `recoverable: true` so the client retries with the partial text as context, or seamlessly continue only if you pass the already-streamed prefix into a fallback model's `assistant` prefill.
3. **How do you stop a user from poisoning or leaking the Semantic Cache across tenants?**
   - Always partition/pre-filter the vector query by `tenant_id` and `safety_tier`, disable caching whenever PII is detected or `cacheable=false` (e.g., private RAG/user-data queries), and enforce a high similarity threshold (`>= 0.94`).
4. **How do you estimate tokens accurately without slowing down the hot path?**
   - Use fast in-process BPE tokenizers (`tiktoken` in Rust/Python, `< 0.2 ms` for 2K tokens) or deterministic byte-length upper bounds (`len(bytes) / 3.5`) for quick pre-flight TPM checks, then reconcile exact tokens from the provider's final `usage` chunk.
5. **Why does TPM rate limiting fail with a naive request counter?**
   - One request with `100K` context tokens consumes the same TPM quota as `100` requests of `1K` tokens. You must reserve `estimated_input + max_output` tokens upfront and refund the unused output delta at stream end.
6. **How do you handle a sudden 10x spike in client reconnects after a mobile network blip?**
   - Serve replay from the short-lived **Redis stream buffer** (`Last-Event-ID`) with exponential backoff + jitter on client reconnects, without re-invoking the LLM!
7. **Where should the Async Rolling Summarizer run, and what if it falls behind?**
   - Run it on a Kafka consumer pool using the `fast` model tier. If the consumer lags behind, `TokenBudgetContextManager` simply falls back to a slightly shorter recent sliding window + the previous `summary_v(N-1)`—never blocking live chat!
8. **How do you prevent prompt injection from overriding system instructions?**
   - Run heuristic + lightweight classifier detection on ingress, isolate untrusted user/tool content in explicit XML/role delimiters, and enforce strict output/tool-call validation before executing any side effect.
9. **How do you handle multi-region deployment when LLM providers are regional?**
   - Route users to the nearest edge region; each region maintains local Redis/Vector caches and regional provider endpoints, with cross-region fallback only when local providers trip their circuit breakers.
10. **What if a client sends two identical messages rapidly (`double-tap`)?**
    - Require an `Idempotency-Key` (`turn_id`) per turn: deduplicate in Redis (`SET NX EX 60`) so the second request attaches to the in-flight stream instead of triggering duplicate GPU inference.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: our AI Chatbot Backend pairs an async **SSE Edge Gateway** with cooperative **`CancellationToken` propagation** so client disconnects immediately stop upstream GPU billing, while a short-lived **Redis stream cursor** enables lossless reconnects. Every sanitized prompt flows through a **Token-Budget Context Builder** (system prompt + async rolling summary + recent turns), then hits a **tenant-isolated Exact + Semantic Prompt Cache**. Cache misses are scored by an **Intelligent Model Router** that picks the cheapest capable tier (`fast` vs `frontier`), enforces **TPM/RPM token buckets**, and fails over across providers via **Circuit Breakers**—delivering `<500ms` p95 TTFT, `99.95%+` availability, and ~65% lower inference cost."*
