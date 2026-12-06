# Centralized Authentication System (OAuth2, JWT, SSO) — Complete HLD & LLD Interview Guide (45-Minute Blueprint)

> **Goal:** After studying this guide, you can drive a 45-minute System Design interview for a **Centralized Authentication & Identity Platform (OAuth 2.1 / OIDC / SSO)** end-to-end—covering **Authorization Code + PKCE**, **Stateless JWT + JWKS Key Rotation**, **Refresh Token Rotation with Reuse Detection**, **Cross-App SSO & SAML/OIDC Federation**, **MFA & Brute-Force Protection**, and **Clean LLD**—calmly and systematically without waiting for prompts.

---

## 0. The 45-Minute Interview Pacing Map

| Time | Phase | What You Must Cover |
| :--- | :--- | :--- |
| **00–05 min** | **1. Requirements & Scope** | **FR:** OAuth2/OIDC login (Auth Code + PKCE), SSO across apps, federated SAML/OIDC IdPs, MFA (TOTP/WebAuthn), token refresh/revocation, RBAC scopes. **NFR:** `< 50 ms` p99 token issue, `< 1 ms` local JWT verify, `99.999%` availability for verification, strict security defaults. |
| **05–09 min** | **2. Back-of-the-Envelope Math** | `50M` MAU / `10M` DAU, `~5K` login/token QPS (peak `20K`), `~500K` local JWT verifications/sec across Resource Servers, Redis sizing (`~8–15 GB` for sessions + refresh families + revocations). |
| **09–13 min** | **3. OAuth2/OIDC Endpoints & Contracts** | `/oauth2/authorize`, `/oauth2/token`, `/oauth2/revoke`, `/.well-known/jwks.json`, `/userinfo`. Access JWT vs ID Token vs Refresh Token schemas & standard `400`/`401`/`403`/`429` errors. |
| **13–17 min** | **4. High-Level Design (HLD)** | Draw full architecture: `User/RP Apps -> Auth Edge -> IdP / AuthZ Server -> Token Service + JWKS -> Session/Refresh Store (Redis) + Identity DB (Postgres) + MFA + Federated IdP`. |
| **17–24 min** | **5. Deep Dive #1: OAuth2, OIDC, SSO & Federation** | **Auth Code + PKCE (`S256`)**, ID Token (`nonce`, `at_hash`) vs Access Token, **SSO central cookie session** + silent auth + Back-Channel Logout, **SAML 2.0 / OIDC federation** & JIT provisioning. |
| **24–31 min** | **6. Deep Dive #2: JWT, JWKS Rotation & Refresh Security** | **Stateless JWT** (`ES256`/`RS256`) + **JWKS rotation** (`ACTIVE` $\rightarrow$ `RETIRING` + **SingleFlight** + negative cache), **Refresh Token Rotation** + **family-wide reuse revocation**, short TTL + Redis revocation list. |
| **31–36 min** | **7. Deep Dive #3: Security & Multi-Region Scale** | Brute-force / credential-stuffing defense (progressive backoff + multi-dim rate limits), **HMAC-SHA256** client secrets, **Argon2id** passwords, **TOTP / WebAuthn**, active-active regional JWKS & session replication. |
| **36–42 min** | **8. LLD (Low-Level Design)** | `AuthorizationServer`, `JWKSKeyRing`, `SingleFlightJWKSCache`, `RefreshTokenManager` (family tracking), `SSOSessionManager`, `FederatedIdPMapper`, `ScopeAuthorizer`. |
| **42–45 min** | **9. Ops, Edge Cases & Follow-ups** | Clock skew (`±30s`), JWKS thundering herd, logout-everywhere vs stateless JWTs, `localStorage` vs `HttpOnly` cookies, rapid-fire Q&A. |

---

## 1. Requirements & Clarification (00–05 min)

### Functional Requirements (FR)
1. **OAuth 2.1 / OIDC Core Flows:** Support **Authorization Code + PKCE (`S256`)** for web/SPA/mobile apps and **Client Credentials** (`client_id` + `client_secret`) for machine-to-machine (M2M) services.
2. **Single Sign-On (SSO):** Log in once on the central IdP (`auth.company.com`) and seamlessly authenticate into multiple first-party and third-party Relying Party (RP) apps (`billing`, `analytics`, `admin`) without re-entering credentials; support **Global Logout**.
3. **Enterprise Federation:** Allow B2B tenants to log in via external **SAML 2.0** or **OIDC** Identity Providers (Okta, Google Workspace, Entra ID) with Just-In-Time (JIT) user provisioning and group-to-role mapping.
4. **Token Lifecycle & Coarse RBAC:** Issue short-lived **Access JWTs**, **OIDC ID Tokens**, and **Rotating Refresh Tokens**; enforce OAuth scopes/roles (`orders:read`, `admin:write`) and immediate token/session revocation.
5. **Multi-Factor Authentication (MFA):** Support **TOTP (RFC 6238)** and **WebAuthn / Passkeys (FIDO2)** step-up authentication.

### Non-Functional Requirements (NFR)
1. **Zero-Hop Verification Latency:** Resource servers/API Gateways must verify Access Tokens locally in **< 1 ms** (no synchronous network call to Auth Server on every API request!).
2. **Low Auth Latency:** Login, PKCE exchange, and token refresh complete in **< 50–100 ms p99** (excluding password hashing CPU budget ~100–200 ms for Argon2id).
3. **Extreme Availability (99.999% Verification, 99.99% Issuance):** Even if the Identity DB is degraded, existing JWT verification at Resource Servers continues unaffected via cached JWKS.
4. **Zero-Trust Security Posture:** No plaintext passwords, client secrets, or refresh tokens in storage; PKCE mandatory for public clients; fail-closed on signature/issuer/audience/expiry errors; automatic theft detection on refresh token reuse.

> **Interview Tip — Lock scope in 30 seconds:**
> *"I'll design a centralized OAuth 2.1 + OIDC Identity Provider supporting Authorization Code + PKCE, cross-app SSO, enterprise SAML/OIDC federation, stateless ES256 JWTs with JWKS rotation, and rotating refresh tokens with reuse detection—targeting ~50M MAU, <1ms local verification, and 99.99% issuance uptime. Does that align with what you'd like to prioritize?"*

---

## 2. Back-of-the-Envelope Estimation (05–09 min)

### Traffic & QPS
- **Scale:** **50M MAU**, **10M DAU**.
- **Interactive Logins:** Suppose each DAU logs in or triggers SSO `1.5` times/day $\rightarrow$ $15\text{M logins/day} \approx \mathbf{175\text{ avg QPS}}$ (peak ~**1,000 login QPS**).
- **Token Refreshes:** Short-lived Access JWT (`10 min` TTL), active user stays online ~1 hr/day $\rightarrow$ ~6 refreshes/DAU/day = `60M refreshes/day` $\approx \mathbf{700\text{ avg QPS}}$ (peak **~3,500–5,000 QPS**).
- **JWKS / API Token Verification (at Gateways & Resource Servers):**
  - If 10M DAU make 50 API calls/day = `500M API calls/day` $\approx$ **6,000 avg QPS** (or **50K–500K QPS** across microservices).
  - Because JWTs are verified **locally in RAM**, Auth Server sees **~0 QPS** from API verification—only background JWKS fetches (`< 10 QPS`).

### Storage & Memory Sizing
1. **Identity DB (PostgreSQL / Spanner — User & Client Records):**
   - `50M` users $\times$ `2 KB` (profile, Argon2id hash, MFA secret, federated links) = **~100 GB** (easily fits on 1 primary + read replicas, or sharded by `user_id`/`tenant_id`).
   - `100K` OAuth clients $\times$ `1 KB` = **~100 MB**.
2. **Hot State Store (Redis Cluster — Sessions, Auth Codes, Refresh Families, Revocations):**
   - **Active SSO Sessions:** `10M` concurrent/daily sessions $\times$ `512 B` = **~5 GB**.
   - **Refresh Token Families:** `20M` active refresh chains $\times$ `256 B` = **~5 GB**.
   - **Short-lived Auth Codes (60s TTL):** `1,000 QPS * 60s` = `60K` keys $\times$ `256 B` = **~15 MB**.
   - **Revocation List (`jti` + `revoked_before`, 15 min TTL):** `< 1M` entries $\times$ `64 B` = **< 64 MB**.
   - **Total Redis RAM:** **~10–12 GB** (plus replication $\rightarrow$ 3-shard Redis cluster with 16 GB/shard).
3. **Security & Audit Logs (Kafka $\rightarrow$ ClickHouse / S3):**
   - `75M` auth events/day $\times$ `500 B` = **~37.5 GB/day** (~1.1 TB/month).

---

## 3. OAuth2 / OIDC Endpoints & Token Contracts (09–13 min)

### Core Protocol Endpoints
| Endpoint | Method | Purpose |
| :--- | :--- | :--- |
| **`/.well-known/openid-configuration`** | `GET` | OIDC Discovery document (issuer, endpoints, supported algs/scopes). |
| **`/.well-known/jwks.json`** | `GET` | Public signing keys (`kid`, `kty`, `alg`, `use`, public key material) cached by Gateways/RPs. |
| **`/oauth2/authorize`** | `GET` | Starts Auth Code + PKCE flow; checks central SSO cookie; renders login/MFA/consent or issues `code`. |
| **`/oauth2/token`** | `POST` | Exchanges `authorization_code` (+ `code_verifier`), `refresh_token`, or `client_credentials` for tokens. |
| **`/oauth2/revoke`** | `POST` | RFC 7009 token revocation (revokes refresh token family + marks active access `jti` revoked). |
| **`/oauth2/logout`** | `GET/POST` | RP-initiated logout; clears IdP SSO session & triggers Back-Channel Logout to participating RPs. |
| **`/oauth2/federate/{provider}/acs`** | `POST` | SAML 2.0 Assertion Consumer Service / OIDC callback for enterprise IdPs. |

### Token Contracts: Access Token vs. ID Token vs. Refresh Token

| Token Type | Format | Audience (`aud`) | Typical TTL | Who Inspects It? |
| :--- | :--- | :--- | :--- | :--- |
| **Access Token** | Signed JWT (`ES256`/`RS256`) | Resource Servers (`api.company.com`) | **5–15 min** | API Gateway & Backend Microservices |
| **ID Token (OIDC)** | Signed JWT (`ES256`/`RS256`) | Client / Relying Party (`client_id`) | **5–15 min** | Client App (authentication proof only—never send as API bearer!) |
| **Refresh Token** | High-entropy opaque string (`256-bit`) | Auth Server only | **7–30 days** (rotating) | Auth Server (`/oauth2/token` & `/revoke`) |

```json
// Access Token JWT Claims
{
  "iss": "https://auth.company.com",
  "sub": "usr_9f8a7b",
  "aud": "https://api.company.com",
  "azp": "app_billing_web",
  "tenant_id": "ten_acme",
  "scope": "orders:read orders:write",
  "roles": ["billing_admin"],
  "iat": 1735689600,
  "exp": 1735690200,
  "jti": "jti_01JXYZ..."
}
```

### Standard Error Semantics (`RFC 6749`)
- **`400 invalid_request` / `invalid_grant`**: Missing PKCE `code_verifier`, tampered verifier, expired/reused auth code, or reused refresh token.
- **`401 invalid_client` / `unauthorized`**: Invalid `client_secret`, expired/invalid JWT signature, or revoked `jti`.
- **`403 insufficient_scope`**: Valid token, missing required OAuth scope/role.
- **`429 too_many_requests`**: Credential-stuffing / brute-force lockout triggered.

---

## 4. High-Level Design (HLD) (13–17 min)

```mermaid
flowchart TB
    User(["Browser / Mobile App / B2B Client"]) --> Edge["Edge WAF + L7 LB\n(IP Rate Limit + TLS Termination)"]
    Edge --> AuthZ["Authorization Server\n(/authorize, SSO Cookie, Consent)"]
    Edge --> TokenSvc["Token Service\n(/token, /revoke, PKCE Verify)"]
    Edge --> FedSvc["Federation Gateway\n(SAML 2.0 ACS / OIDC Broker)"]

    AuthZ --> MFA["MFA Service\n(TOTP / WebAuthn FIDO2)"]
    AuthZ <--> Redis[("Redis Cluster\nSSO Sessions, Auth Codes,\nRefresh Families, Revocation List")]
    TokenSvc <--> Redis
    TokenSvc --> KMS["KMS / HSM\n(Private Signing Keys)"]
    KMS -.->|"Publish Public Keys"| JWKS["JWKS Endpoint\n(/.well-known/jwks.json + CDN)"]

    AuthZ & TokenSvc & FedSvc --> IdentityDB[("Identity DB (Postgres)\nUsers, Clients, Roles, Fed Links")]
    FedSvc <-->|"SAML / OIDC"| ExtIdP["External Enterprise IdP\n(Okta / Entra ID / Google)"]

    User -->|"Authorization: Bearer JWT"| APIGW["API Gateway / Resource Servers\n(Local JWKS Cache + SingleFlight)"]
    APIGW -.->|"Async Poll / kid-miss"| JWKS
    APIGW -.->|"Revocation Check (Critical Routes)"| Redis
    TokenSvc & AuthZ -.->|"Async Security Audit Events"| Kafka["Kafka -> SIEM / Anomaly Detection"]
```

### End-to-End Request Walkthrough
1. **Login Initiation (`GET /oauth2/authorize`):** App redirects user with `client_id`, `redirect_uri`, `scope`, `state`, `nonce`, and `code_challenge` (`S256`).
2. **SSO Check:** Auth Server checks `HttpOnly; Secure; SameSite=Lax` IdP session cookie against Redis.
   - **Hit:** User already has a valid SSO session $\rightarrow$ skip password/MFA (unless `prompt=login` or step-up required) and immediately issue a short-lived `authorization_code` (`60s` TTL).
   - **Miss:** Render login + MFA challenge (or redirect to enterprise SAML/OIDC IdP). On success, create SSO session in Redis and issue `authorization_code`.
3. **Token Exchange (`POST /oauth2/token`):** App exchanges `code` + `code_verifier` (plus `client_secret` for confidential clients). Token Service atomically consumes the `code` in Redis, verifies `BASE64URL(SHA256(code_verifier)) == code_challenge`, signs **Access JWT** + **ID Token** via KMS/signing key (`kid`), and stores a hashed **Refresh Token** (`family_id`, `gen=1`).
4. **API Access (`< 1 ms`):** Client sends `Authorization: Bearer <access_jwt>`. API Gateway verifies signature using its locally cached **JWKS** public keys, validates `exp`/`iss`/`aud`/`scope`, optionally checks the Redis revocation set on sensitive endpoints, and forwards trusted `X-Auth-*` headers.

---

## 5. Deep Dive #1: OAuth2 + PKCE, OIDC Tokens, SSO & Federation (17–24 min)

### 5.1 Authorization Code + PKCE (`S256`)
- **Why Implicit & Password Grants are dead (OAuth 2.1):** Implicit leaks tokens in URL fragments/browser history; Resource Owner Password Credentials (ROPC) exposes raw passwords to third-party apps.
- **How PKCE stops authorization code interception:**
  1. Client generates a high-entropy `code_verifier` (43–128 chars) and sends `code_challenge = BASE64URL(SHA256(code_verifier))`, `code_challenge_method = S256` to `/authorize`.
  2. Even if malware intercepts the `authorization_code` on redirect, it cannot exchange it at `/token` without the original `code_verifier` (preimage resistance of SHA-256).
  3. **Strict Rule:** Enforce `S256` only (reject `plain`), bind `code` to `(client_id, redirect_uri)`, and make `code` **single-use** via atomic `GETDEL` in Redis. If an already-used `code` is replayed, revoke any tokens issued from it!

### 5.2 OIDC ID Token vs. Access Token
- **ID Token** proves *authentication* ("who logged in and when") to the **client app**:
  - Must contain `aud = client_id`, `nonce` (replayed from `/authorize` to prevent token injection), `auth_time`, and `at_hash` (leftmost 128 bits of `SHA-256(access_token)` base64url-encoded—cryptographically binding ID Token to Access Token).
- **Access Token** proves *authorization* ("what APIs and scopes are permitted") to **Resource Servers**:
  - Contains `aud = api_identifier`, `scope`, `roles`, `tenant_id`, `jti`.

### 5.3 Cross-App SSO & Global Logout
- **Central SSO Session:** Stored on the IdP origin (`auth.company.com`) via an opaque `sid` cookie (`HttpOnly`, `Secure`, `SameSite=Lax`). Because each RP (`billing.company.com`, `analytics.company.com`) redirects through `auth.company.com/authorize`, the browser automatically sends the IdP cookie—enabling seamless SSO across distinct top-level domains too!
- **Tracking Participating RPs:** The `SSOSession` record in Redis stores `participating_clients: Set[client_id]` and `refresh_families: Set[family_id]`.
- **Global Logout (`/oauth2/logout`):**
  1. Delete `SSOSession` from Redis and clear the IdP cookie.
  2. Revoke all associated `refresh_families` so no RP can mint new tokens.
  3. Set `revoked_before:<user_id> = now()` in Redis + send **OIDC Back-Channel Logout** (`logout_token` JWT pushed server-to-server) to participating RPs so they clear local sessions immediately.

### 5.4 Enterprise Federation (SAML 2.0 & External OIDC)
- **Routing:** User enters `alice@acme.com` $\rightarrow$ **Home Realm Discovery (HRD)** maps domain `acme.com` to Acme's configured IdP (e.g., Okta SAML or Entra OIDC).
- **SAML 2.0 Security Checks:** Validate XML signature against Acme's pinned X.509 cert (prevent XML Signature Wrapping attacks by canonicalizing and validating the exact `<Assertion>` element), verify `InResponseTo` matches our `AuthnRequest` ID, verify `AudienceRestriction`, `Recipient`, `NotBefore`/`NotOnOrAfter`, and enforce single-use `AssertionID` in Redis (replay protection).
- **JIT Provisioning & Subject Mapping:** Map `(idp_id, external_sub)` $\rightarrow$ internal `user_id` (never key solely on mutable `email`!). Normalize external IdP groups (e.g., `"Okta-Finance-Admins"`) to internal RBAC roles via tenant mapping rules.

---

## 6. Deep Dive #2: Stateless JWT, JWKS Rotation & Refresh Security (24–31 min)

### 6.1 JWKS Key Rotation & SingleFlight Cache
```mermaid
sequenceDiagram
    autonumber
    participant TokenSvc as Token Service
    participant JWKS as JWKS Endpoint / CDN
    participant GW as API Gateway (100 nodes)

    Note over TokenSvc,JWKS: Phase 1: Pre-publish new key k2 (Status=NEXT)
    TokenSvc->>JWKS: Publish {k1 (ACTIVE), k2 (NEXT)}
    Note over TokenSvc,JWKS: Phase 2: Wait > JWKS cache TTL (e.g. 15 min)
    TokenSvc->>TokenSvc: Promote k2 -> ACTIVE, k1 -> RETIRING
    GW->>GW: Sees incoming JWT with kid=k2 (cache miss!)
    GW->>JWKS: SingleFlight coalesces 1,000 misses -> 1 HTTP GET
    JWKS-->>GW: Returns {k1 (RETIRING), k2 (ACTIVE)}
    Note over TokenSvc,JWKS: Phase 3: After max_access_ttl (15 min), retire k1
```
- **Why 3-phase rotation?** If you start signing with `k2` before RPs/Gateways can fetch `k2`, valid requests fail with `401`. Pre-publishing `k2` + keeping `k1` as `RETIRING` until all `k1`-signed tokens expire guarantees **zero dropped requests**.
- **Anti-DDoS on Unknown `kid`:** Combine **SingleFlight** (deduplicate concurrent refreshes per gateway node) with a **negative-cache cooldown** (e.g., max 1 JWKS fetch per 10 seconds) so attackers flooding random `kid` headers cannot DDoS the IdP.

### 6.2 Refresh Token Rotation & Reuse-Detection Family Revocation
- **The Threat:** If an attacker steals a long-lived Refresh Token from XSS or device backup, both the victim and attacker hold valid refresh tokens.
- **The Solution (Token Family Tracking):**
  1. Login creates a `family_id` with `generation = 1` and stores `HMAC-SHA256(refresh_token)` in Redis.
  2. Each `/oauth2/token` refresh **atomically** (via Redis Lua script) rotates `generation -> generation + 1`, invalidating the old token and returning a brand-new Refresh Token.
  3. **Reuse Detection:** If an **already-consumed** refresh token (`gen < current_gen`) is presented again, either the attacker replayed a stolen token *or* the legitimate user replayed after the attacker rotated it. Either way, the family is compromised $\rightarrow$ **immediately revoke the entire `family_id`** and force re-authentication!
  4. *Practical Nuance:* Mobile networks sometimes retry a refresh request after timeout (`1–3s` race). Support an optional **tiny grace window (e.g., 5s)** returning the *same* rotated response only if hashed idempotency matches, OR strict zero-grace revocation in high-security tenants.

### 6.3 Stateless JWTs vs. Immediate Revocation
- Pure stateless JWTs cannot be revoked before `exp`. Balance scale and control with a **hybrid model**:
  1. Keep Access JWTs **short-lived (5–15 min)** so compromise windows naturally decay.
  2. Maintain a **compact Redis Revocation Set** (`revoked:jti:<id>` + `revoked_before:<user_id>` with TTL = `max_access_ttl`).
  3. Standard read endpoints verify purely locally; **high-risk endpoints** (password change, wire transfer, admin actions) perform a sub-ms Redis check (or subscribe to a lightweight **in-memory Bloom/pubsub revocation stream** pushed to Gateways).

---

## 7. Deep Dive #3: Security & Multi-Region Scale (31–36 min)

### 7.1 Brute-Force & Credential-Stuffing Protection
- **Multi-Dimensional Rate Limiting (Redis):**
  - Per-IP (`20 req/min` on `/login`) + Per-Account (`5 failed attempts` $\rightarrow$ exponential backoff `2s, 4s, 8s...` or step-up CAPTCHA/WebAuthn) + Per-Subnet/ASN anomaly detection.
  - **No User Enumeration:** Always return generic `"Invalid credentials"` and run a dummy constant-time Argon2id check even when email doesn't exist (prevents timing side-channels!).
- **Password & Client Secret Hashing:**
  - **User Passwords:** **Argon2id** (memory-hard, resists GPU/ASIC cracking). Offload to a dedicated CPU-isolated worker pool so login floods don't starve `/token` refresh threads!
  - **API / OAuth Client Secrets:** High-entropy random keys (`256-bit`) hashed with **`HMAC-SHA256(pepper, secret)`** + `hmac.compare_digest` (`O(1)` sub-ms, safe against timing attacks).

### 7.2 Multi-Factor Authentication (TOTP & WebAuthn)
- **TOTP (RFC 6238):** Encrypt shared seed at rest via envelope encryption (KMS); accept `±1` 30-second time step for clock drift; enforce **single-use per time-step** in Redis (`used_totp:<user_id>:<step>`) to prevent replay within the 30s window.
- **WebAuthn / Passkeys (Phishing-Resistant):** Store per-user `(credential_id, public_key, sign_count)` + bind challenge to exact `rpId` (`auth.company.com`) and `origin`—making phishing domains mathematically unable to replay assertions.

### 7.3 Multi-Region Active-Active Architecture
- **Signing & JWKS:** Each region runs KMS/HSM keys; either share a globally replicated **JWKS registry** (each region has its own active `kid`, e.g., `us-east-k1`, `eu-west-k1`, all published in unified `/.well-known/jwks.json`) so any region can verify any region's JWTs with **zero cross-region coordination**!
- **Session & Refresh State:** Pin user/tenant home region via GeoDNS/session token prefix, or replicate SSO/revocation events asynchronously (`< 1s`) across regions via Kafka/CRDTs. On rare cross-region failover, fall back to re-login if refresh state isn't yet replicated (fail-safe).

---

## 8. Low-Level Design (LLD) (36–42 min)

```mermaid
classDiagram
    class AuthorizationServer {
        -ClientRegistry clients
        -UserStore users
        -SSOSessionManager ssoManager
        -AuthCodeStore authCodes
        -TokenService tokenService
        -LoginRateLimiter rateLimiter
        +authorize(AuthorizeRequest) AuthorizeResponse
        +exchangeToken(TokenRequest) TokenResponse
        +logout(LogoutRequest) void
    }
    class JWKSKeyRing {
        -Dict~String, SigningKey~ keys
        -String activeKid
        +rotateKey() SigningKey
        +getPublicJWKS() Dict
        +signJwt(claims) String
        +verifySignature(token, publicKey) bool
    }
    class SingleFlightJWKSCache {
        -Dict~String, Dict~ cachedKeys
        -Dict~String, Future~ inFlight
        -float negativeCacheCooldown
        +getKey(kid) PublicKey
    }
    class RefreshTokenManager {
        -Dict~String, RefreshFamily~ families
        -Dict~String, RefreshRecord~ tokenIndex
        +issueFamily(userId, clientId, scopes) String
        +rotate(rawToken) RotateResult
        +revokeFamily(familyId) void
    }
    class SSOSessionManager {
        -Dict~String, SSOSession~ sessions
        +createSession(userId, authTime) SSOSession
        +getSession(sessionId) SSOSession
        +addParticipatingClient(sessionId, clientId, familyId) void
        +revokeSession(sessionId) List~String~
    }
    class FederatedIdPMapper {
        -Dict~String, IdentityProviderConfig~ providers
        +authenticateAssertion(providerId, assertion) UserAccount
    }
    class ScopeAuthorizer {
        -SingleFlightJWKSCache jwksCache
        -RevocationStore revocations
        +verifyAccessToken(bearerJwt, requiredScopes, audience) TokenClaims
    }

    AuthorizationServer --> SSOSessionManager
    AuthorizationServer --> RefreshTokenManager
    AuthorizationServer --> FederatedIdPMapper
    AuthorizationServer --> JWKSKeyRing : signs tokens
    ScopeAuthorizer --> SingleFlightJWKSCache : fetches public keys
    SingleFlightJWKSCache ..> JWKSKeyRing : /.well-known/jwks.json
```

### Key LLD Patterns & Why They Impress Interviewers
1. **Token Family State Machine (`RefreshTokenManager`):** Tracks `(family_id, current_generation, revoked)` + `HMAC-SHA256` token hashes. Presenting any consumed generation transitions the entire family to `REVOKED` atomically.
2. **SingleFlight + Negative Caching (`SingleFlightJWKSCache`):** Coalesces concurrent unknown-`kid` misses into a single JWKS fetch and rate-limits invalid `kid` probes.
3. **Key Lifecycle Management (`JWKSKeyRing`):** Separates `ACTIVE` (signing + verifying) from `RETIRING` (verifying only) keys so rotation never causes `401` spikes.
4. **Strategy / Adapter for Federation (`FederatedIdPMapper`):** Normalizes external SAML/OIDC claims and group mappings into internal `UserAccount` + RBAC roles via JIT provisioning.
5. **Zero-Trust Guard (`ScopeAuthorizer`):** Enforces `iss`, `aud`, `exp` (with bounded clock skew), `scope`, and both `jti` + `revoked_before` revocation checks.

*(See runnable reference implementation in [centralized_auth_system_lld.py](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/centralized_auth_system_lld.py).)*

---

## 9. Reliability, Ops & Rapid-Fire Interview Q&A (42–45 min)

### Operational Must-Mentions
- **Clock Skew Tolerance:** Allow small leeway (`±30 seconds`) on JWT `exp`/`nbf` checks across distributed nodes synced with NTP/Chrony.
- **Golden Signals & Security Alerts:** Monitor `token_exchange_latency_ms`, `jwks_cache_miss_rate`, `refresh_reuse_attacks_detected` (paging alert if spike!), `login_failure_ratio` (credential-stuffing detector), and `5xx` on IdP endpoints.
- **Secret & Key Hygiene:** Never log raw `access_token`, `refresh_token`, `code_verifier`, or `client_secret`; redact `Authorization` headers in all gateway/service logs.

### Top 10 Rapid-Fire Interview Follow-ups
1. **Where should a browser SPA store Access & Refresh Tokens?**
   - **Never in `localStorage`** (vulnerable to XSS!). Prefer the **BFF (Backend-for-Frontend) pattern** keeping tokens server-side behind an `HttpOnly; Secure; SameSite=Lax` cookie, or keep short-lived Access Tokens in **JS memory only** + Refresh Token in an `HttpOnly; SameSite=Strict` cookie.
2. **Why `ES256` (ECDSA P-256) vs `RS256` (RSA-2048) for JWT signing?**
   - `ES256` produces much smaller signatures (`64 bytes` vs `256 bytes`), faster signing, and equivalent security strength (`128-bit`)—cutting JWT header size on every API call.
3. **Why is PKCE required even for confidential clients in OAuth 2.1?**
   - It protects the front-channel `/authorize` $\rightarrow$ browser redirect $\rightarrow$ callback hop against authorization code injection/interception before `client_secret` is ever used on the back-channel.
4. **How do you revoke a compromised user immediately if JWTs are stateless?**
   - Revoke their Refresh Token families + SSO session immediately, and push `(revoked_before:<user_id> = now)` to Redis (and optionally an async pubsub stream to API Gateways) with TTL equal to max Access Token lifetime (`15 min`).
5. **What happens if Redis goes down?**
   - Existing Access JWTs continue working (`0` impact on Resource Servers!). Refresh/login degrades unless you run Redis Sentinel/Cluster across 3 AZs (and optionally fall back to DB-backed refresh lookup at reduced throughput).
6. **How do you prevent an attacker from probing random `kid`s to DDoS your JWKS endpoint?**
   - **SingleFlight** per gateway node + **10s negative-cache cooldown** on failed `kid` refreshes + serving `/.well-known/jwks.json` via CDN/edge cache.
7. **How does `at_hash` in an OIDC ID Token protect clients?**
   - It binds the ID Token cryptographically to a specific Access Token (`left_half(SHA256(access_token))`), preventing mix-up/substitution attacks where an attacker pairs a victim's ID Token with the attacker's Access Token.
8. **How do you handle a legitimate mobile client retrying a Refresh Token request after a network timeout?**
   - Either use a **very short grace window (e.g., 3–5s)** keyed on `(old_token_hash)` returning the cached new pair, or revoke strictly and let the mobile app prompt re-auth/SSO silently.
9. **How do you separate Argon2id CPU load from token refresh traffic?**
   - Run `/login` (password verification) on an isolated worker pool/service with strict per-IP rate limits so a credential-stuffing attack exhausting Argon2id CPU never starves `/oauth2/token` refresh or `JWKS` endpoints.
10. **What is the difference between OAuth2 `revoke` and OIDC `logout`?**
    - `/oauth2/revoke` revokes a specific client's token/refresh family while leaving the user's central SSO session alive; `/oauth2/logout` terminates the central SSO session and triggers Back-Channel Logout across all participating RPs.

---

## 10. 60-Second Closing Summary (Deliver This at Minute 44!)

> *"To summarize: we built a centralized OAuth 2.1 + OIDC Identity Provider separating **interactive issuance** (Auth Server, MFA, SAML/OIDC Federation) from **zero-hop local verification** (API Gateways + Resource Servers caching `/.well-known/jwks.json` via SingleFlight). All interactive logins use **Authorization Code + PKCE (`S256`)**, issuing short-lived **ES256 Access JWTs**, bound **ID Tokens**, and **HMAC-hashed Rotating Refresh Tokens** with family-wide reuse detection. Cross-app **SSO** runs on a central `HttpOnly` session in Redis with Back-Channel Logout, while **Argon2id**, **WebAuthn**, and multi-dimensional rate limits protect against credential stuffing at 50M-MAU scale."*
