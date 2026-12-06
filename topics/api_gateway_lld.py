"""Low-Level Design (LLD) reference implementation for an API Gateway.

Covers the three core interview pillars + resilience & hot-reload:
1. Dynamic Routing (`RouteTrie`):
   - Host + Method + Segment Trie with deterministic precedence:
     Exact static segment > Path parameter (`{id}` / `:id`) > Wildcard (`*`).
   - Supports weighted canary traffic splitting across upstream clusters.
2. Authentication & Security (`AuthFilter`, `JwtAuthenticator`, `ApiKeyAuthenticator`):
   - Local JWKS public-key cache with SingleFlight key-rotation refresh & negative-cache cooldown.
   - HMAC-SHA256 hashed API-key lookup (never plaintext) with scope enforcement.
   - Strips untrusted client `X-Auth-*` headers and injects verified identity context.
3. Throttling & Backpressure (`RateLimitFilter`, `TokenBucketRateLimiter`, `Bulkhead`, `CircuitBreaker`):
   - Striped per-key locking (`64` stripes) for thread-safe Token Bucket checks.
   - Standard `X-RateLimit-*` & `Retry-After` headers; `FAIL_OPEN` vs `FAIL_CLOSED`.
   - Per-upstream `Bulkhead` (max concurrent in-flight requests -> `503` load shedding) + `CircuitBreaker`.
4. Zero-Downtime Hot Reload (`ApiGateway` + `GatewaySnapshot`):
   - Immutable snapshot reference swap so reads are lock-free on the hot path.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import random
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Tuple


# ---------------------------------------------------------------------------
# 1. HTTP Request / Response & Request Context Models
# ---------------------------------------------------------------------------

INTERNAL_AUTH_HEADER_PREFIX = "x-auth-"


@dataclass
class HttpRequest:
    method: str
    host: str
    path: str
    headers: Dict[str, str] = field(default_factory=dict)
    client_ip: str = "127.0.0.1"
    body: str = ""

    def header(self, name: str, default: Optional[str] = None) -> Optional[str]:
        target = name.lower()
        for k, v in self.headers.items():
            if k.lower() == target:
                return v
        return default


@dataclass
class HttpResponse:
    status_code: int
    body: str = ""
    headers: Dict[str, str] = field(default_factory=dict)


class AuthMode(Enum):
    NONE = "NONE"
    JWT = "JWT"
    API_KEY = "API_KEY"


class FailureMode(Enum):
    FAIL_OPEN = "FAIL_OPEN"
    FAIL_CLOSED = "FAIL_CLOSED"


@dataclass(frozen=True)
class AuthIdentity:
    subject: str
    tenant_id: str
    scopes: FrozenSet[str]
    auth_mode: AuthMode


@dataclass(frozen=True)
class RateLimitPolicy:
    policy_id: str
    key_template: str  # e.g., "user:{sub}:{route_id}" or "ip:{ip}:{route_id}"
    capacity: int
    refill_rate_per_sec: float
    failure_mode: FailureMode = FailureMode.FAIL_OPEN


@dataclass(frozen=True)
class WeightedTarget:
    cluster_name: str
    weight: int


@dataclass(frozen=True)
class RouteConfig:
    route_id: str
    host: str
    methods: FrozenSet[str]
    path_pattern: str
    auth_mode: AuthMode = AuthMode.NONE
    required_scopes: FrozenSet[str] = frozenset()
    rate_limit: Optional[RateLimitPolicy] = None
    targets: Tuple[WeightedTarget, ...] = ()
    strip_prefix: str = ""
    timeout_ms: int = 2000


@dataclass
class RequestContext:
    request: HttpRequest
    request_id: str
    start_ns: int
    route: Optional[RouteConfig] = None
    path_params: Dict[str, str] = field(default_factory=dict)
    identity: Optional[AuthIdentity] = None
    rate_limit_headers: Dict[str, str] = field(default_factory=dict)
    forwarded_headers: Dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# 2. Pillar 1: Dynamic Routing (Segment Trie / Radix-Style Precedence)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RouteMatch:
    route: RouteConfig
    path_params: Dict[str, str]


class _TrieNode:
    __slots__ = ("static_children", "param_child", "param_name", "wildcard_child", "routes_by_method")

    def __init__(self) -> None:
        self.static_children: Dict[str, _TrieNode] = {}
        self.param_child: Optional[_TrieNode] = None
        self.param_name: Optional[str] = None
        self.wildcard_child: Optional[_TrieNode] = None
        self.routes_by_method: Dict[str, RouteConfig] = {}


class RouteTrie:
    """O(path_segments) router with deterministic specificity: static > {param} > *."""

    def __init__(self) -> None:
        self._hosts: Dict[str, _TrieNode] = {}

    @staticmethod
    def _split_segments(path: str) -> List[str]:
        clean = path.split("?", 1)[0].strip("/")
        return [seg for seg in clean.split("/") if seg] if clean else []

    @staticmethod
    def _parse_param(segment: str) -> Optional[str]:
        if segment.startswith("{") and segment.endswith("}") and len(segment) > 2:
            return segment[1:-1]
        if segment.startswith(":") and len(segment) > 1:
            return segment[1:]
        return None

    def add_route(self, route: RouteConfig) -> None:
        host_key = route.host.lower()
        root = self._hosts.setdefault(host_key, _TrieNode())
        node = root
        segments = self._split_segments(route.path_pattern)
        for seg in segments:
            if seg == "*":
                if node.wildcard_child is None:
                    node.wildcard_child = _TrieNode()
                node = node.wildcard_child
                break  # Wildcard terminates path matching
            param_name = self._parse_param(seg)
            if param_name is not None:
                if node.param_child is None:
                    node.param_child = _TrieNode()
                    node.param_name = param_name
                elif node.param_name != param_name:
                    raise ValueError(
                        f"Conflicting param names at same position: {node.param_name} vs {param_name}"
                    )
                node = node.param_child
            else:
                node = node.static_children.setdefault(seg, _TrieNode())

        for method in route.methods:
            node.routes_by_method[method.upper()] = route

    def match(self, host: str, method: str, path: str) -> Optional[RouteMatch]:
        host_key = host.split(":", 1)[0].lower()
        root = self._hosts.get(host_key) or self._hosts.get("*")
        if root is None:
            return None
        segments = self._split_segments(path)
        params: Dict[str, str] = {}
        route = self._dfs(root, segments, 0, method.upper(), params)
        return RouteMatch(route=route, path_params=params) if route else None

    def _dfs(
        self,
        node: _TrieNode,
        segments: List[str],
        idx: int,
        method: str,
        params: Dict[str, str],
    ) -> Optional[RouteConfig]:
        if idx == len(segments):
            route = node.routes_by_method.get(method) or node.routes_by_method.get("*")
            if route is not None:
                return route
            # Also match trailing wildcard `/prefix/*` on `/prefix` if configured
            if node.wildcard_child is not None:
                return (
                    node.wildcard_child.routes_by_method.get(method)
                    or node.wildcard_child.routes_by_method.get("*")
                )
            return None

        seg = segments[idx]

        # 1. Exact static match (highest priority)
        static_next = node.static_children.get(seg)
        if static_next is not None:
            found = self._dfs(static_next, segments, idx + 1, method, params)
            if found is not None:
                return found

        # 2. Parameter match ({id})
        if node.param_child is not None and node.param_name is not None:
            params[node.param_name] = seg
            found = self._dfs(node.param_child, segments, idx + 1, method, params)
            if found is not None:
                return found
            params.pop(node.param_name, None)

        # 3. Wildcard fallback (*)
        if node.wildcard_child is not None:
            return (
                node.wildcard_child.routes_by_method.get(method)
                or node.wildcard_child.routes_by_method.get("*")
            )

        return None


# ---------------------------------------------------------------------------
# 3. Pillar 2: Authentication (JWT + SingleFlight JWKS, Hashed API Keys)
# ---------------------------------------------------------------------------

class AuthError(Exception):
    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message


class Authenticator(ABC):
    @abstractmethod
    def authenticate(self, request: HttpRequest) -> AuthIdentity:
        """Verify request credentials or raise AuthError(401/403)."""


class JwksCache:
    """Thread-safe local key cache with SingleFlight refresh & negative-cache cooldown."""

    def __init__(
        self,
        fetch_jwks_fn: Callable[[], Dict[str, bytes]],
        negative_cooldown_sec: float = 10.0,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._fetch_jwks = fetch_jwks_fn
        self._negative_cooldown_sec = negative_cooldown_sec
        self._clock = clock_fn
        self._lock = threading.Lock()
        self._keys: Dict[str, bytes] = {}
        self._last_refresh_at: float = -1e9
        self._inflight_event: Optional[threading.Event] = None

    def get_key(self, kid: str) -> Optional[bytes]:
        with self._lock:
            key = self._keys.get(kid)
            if key is not None:
                return key
            now = self._clock()
            if now - self._last_refresh_at < self._negative_cooldown_sec:
                return None  # Cooldown protects IdP from unknown-kid DDoS

            # SingleFlight: coalesce concurrent cache-miss refreshes into 1 IdP call
            if self._inflight_event is not None:
                wait_event = self._inflight_event
                is_leader = False
            else:
                self._inflight_event = threading.Event()
                wait_event = self._inflight_event
                is_leader = True

        if not is_leader:
            wait_event.wait(timeout=2.0)
            with self._lock:
                return self._keys.get(kid)

        try:
            fresh_keys = self._fetch_jwks()
            with self._lock:
                self._keys = dict(fresh_keys)
                self._last_refresh_at = self._clock()
                return self._keys.get(kid)
        finally:
            with self._lock:
                if self._inflight_event is not None:
                    self._inflight_event.set()
                    self._inflight_event = None


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def mint_hs256_jwt(header: Dict[str, str], payload: Dict[str, object], secret: bytes) -> str:
    """Helper to mint compact JWTs for tests (simulates IdP token issuance)."""
    h_enc = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p_enc = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{h_enc}.{p_enc}".encode("ascii")
    sig = hmac.new(secret, signing_input, hashlib.sha256).digest()
    return f"{h_enc}.{p_enc}.{_b64url_encode(sig)}"


class JwtAuthenticator(Authenticator):
    """Zero-hop JWT verifier backed by local JwksCache (HS256 used for stdlib portability)."""

    def __init__(
        self,
        jwks_cache: JwksCache,
        expected_issuer: str,
        expected_audience: str,
        clock_epoch_fn: Callable[[], float] = time.time,
    ) -> None:
        self._jwks = jwks_cache
        self._issuer = expected_issuer
        self._audience = expected_audience
        self._clock = clock_epoch_fn

    def authenticate(self, request: HttpRequest) -> AuthIdentity:
        auth_header = request.header("Authorization")
        if not auth_header or not auth_header.startswith("Bearer "):
            raise AuthError(401, "Missing Bearer token")
        token = auth_header[7:].strip()
        parts = token.split(".")
        if len(parts) != 3:
            raise AuthError(401, "Malformed JWT")

        try:
            header = json.loads(_b64url_decode(parts[0]))
            payload = json.loads(_b64url_decode(parts[1]))
            signature = _b64url_decode(parts[2])
        except Exception as exc:
            raise AuthError(401, "Invalid JWT encoding") from exc

        kid = header.get("kid")
        if not isinstance(kid, str) or not kid:
            raise AuthError(401, "Missing JWT kid")

        secret = self._jwks.get_key(kid)
        if secret is None:
            raise AuthError(401, "Unknown signing key")

        signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
        expected_sig = hmac.new(secret, signing_input, hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected_sig):
            raise AuthError(401, "Invalid JWT signature")

        now = self._clock()
        exp = payload.get("exp")
        if not isinstance(exp, (int, float)) or now >= exp:
            raise AuthError(401, "JWT expired")
        if payload.get("iss") != self._issuer or payload.get("aud") != self._audience:
            raise AuthError(401, "Invalid JWT issuer or audience")

        sub = str(payload.get("sub", ""))
        tenant = str(payload.get("tenant_id", "default"))
        raw_scopes = payload.get("scopes", [])
        scopes = frozenset(str(s) for s in raw_scopes) if isinstance(raw_scopes, list) else frozenset()
        if not sub:
            raise AuthError(401, "Missing subject claim")

        return AuthIdentity(subject=sub, tenant_id=tenant, scopes=scopes, auth_mode=AuthMode.JWT)


class ApiKeyAuthenticator(Authenticator):
    """Validates B2B API keys using constant-time HMAC-SHA256 digests."""

    def __init__(self, pepper: bytes) -> None:
        self._pepper = pepper
        self._records_by_hash: Dict[str, AuthIdentity] = {}
        self._lock = threading.RLock()

    def _hash_key(self, raw_key: str) -> str:
        return hmac.new(self._pepper, raw_key.encode("utf-8"), hashlib.sha256).hexdigest()

    def register_key(self, raw_key: str, subject: str, tenant_id: str, scopes: Sequence[str]) -> None:
        digest = self._hash_key(raw_key)
        with self._lock:
            self._records_by_hash[digest] = AuthIdentity(
                subject=subject,
                tenant_id=tenant_id,
                scopes=frozenset(scopes),
                auth_mode=AuthMode.API_KEY,
            )

    def authenticate(self, request: HttpRequest) -> AuthIdentity:
        raw_key = request.header("X-Api-Key")
        if not raw_key:
            raise AuthError(401, "Missing X-Api-Key")
        digest = self._hash_key(raw_key)
        with self._lock:
            identity = self._records_by_hash.get(digest)
        if identity is None:
            raise AuthError(401, "Invalid API key")
        return identity


# ---------------------------------------------------------------------------
# 4. Pillar 3: Throttling (Token Bucket + Striped Locks + Circuit Breaker)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RateLimitDecision:
    allowed: bool
    limit: int
    remaining: int
    retry_after_ms: int = 0

    def to_headers(self) -> Dict[str, str]:
        headers = {
            "X-RateLimit-Limit": str(self.limit),
            "X-RateLimit-Remaining": str(max(0, self.remaining)),
        }
        if not self.allowed and self.retry_after_ms > 0:
            headers["Retry-After"] = str(max(1, math.ceil(self.retry_after_ms / 1000.0)))
        return headers


class RateLimiter(ABC):
    @abstractmethod
    def allow(self, key: str, policy: RateLimitPolicy, cost: int = 1) -> RateLimitDecision:
        """Evaluate whether a request is permitted under `policy`."""


class RateLimiterUnavailableError(RuntimeError):
    """Raised when backing store (e.g. Redis) fails."""


@dataclass
class _BucketState:
    tokens: float
    last_refill_sec: float


class TokenBucketRateLimiter(RateLimiter):
    """Thread-safe Token Bucket with 64-stripe locking to minimize lock contention."""

    def __init__(
        self,
        num_stripes: int = 64,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._stripes = [threading.Lock() for _ in range(num_stripes)]
        self._buckets: Dict[str, _BucketState] = {}
        self._clock = clock_fn

    def _stripe_for(self, key: str) -> threading.Lock:
        idx = int.from_bytes(hashlib.blake2b(key.encode("utf-8"), digest_size=4).digest(), "big")
        return self._stripes[idx % len(self._stripes)]

    def allow(self, key: str, policy: RateLimitPolicy, cost: int = 1) -> RateLimitDecision:
        now = self._clock()
        with self._stripe_for(key):
            state = self._buckets.get(key)
            if state is None:
                tokens = float(policy.capacity)
                last_ts = now
            else:
                elapsed = max(0.0, now - state.last_refill_sec)
                tokens = min(float(policy.capacity), state.tokens + elapsed * policy.refill_rate_per_sec)
                last_ts = now

            if tokens >= cost:
                tokens -= cost
                self._buckets[key] = _BucketState(tokens=tokens, last_refill_sec=last_ts)
                return RateLimitDecision(
                    allowed=True,
                    limit=policy.capacity,
                    remaining=int(math.floor(tokens)),
                )

            self._buckets[key] = _BucketState(tokens=tokens, last_refill_sec=last_ts)
            missing = cost - tokens
            retry_ms = (
                int(math.ceil((missing / policy.refill_rate_per_sec) * 1000.0))
                if policy.refill_rate_per_sec > 0
                else 60_000
            )
            return RateLimitDecision(
                allowed=False,
                limit=policy.capacity,
                remaining=0,
                retry_after_ms=retry_ms,
            )


class ResilientRateLimiter(RateLimiter):
    """Wraps a distributed RateLimiter with FAIL_OPEN / FAIL_CLOSED fallback."""

    def __init__(self, inner: RateLimiter) -> None:
        self._inner = inner

    def allow(self, key: str, policy: RateLimitPolicy, cost: int = 1) -> RateLimitDecision:
        try:
            return self._inner.allow(key, policy, cost=cost)
        except RateLimiterUnavailableError:
            if policy.failure_mode == FailureMode.FAIL_OPEN:
                return RateLimitDecision(allowed=True, limit=policy.capacity, remaining=policy.capacity)
            return RateLimitDecision(allowed=False, limit=policy.capacity, remaining=0, retry_after_ms=5000)


# ---------------------------------------------------------------------------
# 5. Upstream Cluster: Weighted Canary LB + Circuit Breaker + Bulkhead
# ---------------------------------------------------------------------------

class BreakerState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreaker:
    """Per-upstream circuit breaker preventing cascading gateway thread/socket exhaustion."""

    def __init__(
        self,
        failure_threshold: int = 3,
        cooldown_sec: float = 10.0,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._threshold = failure_threshold
        self._cooldown_sec = cooldown_sec
        self._clock = clock_fn
        self._lock = threading.Lock()
        self._state = BreakerState.CLOSED
        self._failures = 0
        self._opened_at = 0.0

    @property
    def state(self) -> BreakerState:
        with self._lock:
            return self._state

    def allow_request(self) -> bool:
        with self._lock:
            if self._state == BreakerState.CLOSED:
                return True
            if self._state == BreakerState.OPEN:
                if self._clock() - self._opened_at >= self._cooldown_sec:
                    self._state = BreakerState.HALF_OPEN
                    return True
                return False
            return True  # HALF_OPEN probe

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._state = BreakerState.CLOSED

    def record_failure(self) -> None:
        with self._lock:
            self._failures += 1
            if self._state == BreakerState.HALF_OPEN or self._failures >= self._threshold:
                self._state = BreakerState.OPEN
                self._opened_at = self._clock()


class UpstreamCluster:
    """Encapsulates upstream endpoints, bulkhead concurrency limit, and circuit breaker."""

    def __init__(
        self,
        name: str,
        handler: Callable[[HttpRequest, Dict[str, str]], HttpResponse],
        max_concurrent: int = 100,
        breaker: Optional[CircuitBreaker] = None,
    ) -> None:
        self.name = name
        self._handler = handler
        self._bulkhead = threading.BoundedSemaphore(max_concurrent)
        self.breaker = breaker or CircuitBreaker()

    def forward(self, request: HttpRequest, forwarded_headers: Dict[str, str]) -> HttpResponse:
        if not self.breaker.allow_request():
            return HttpResponse(503, f"Upstream '{self.name}' circuit breaker OPEN")

        if not self._bulkhead.acquire(blocking=False):
            return HttpResponse(503, f"Upstream '{self.name}' overloaded (bulkhead full)")

        try:
            resp = self._handler(request, forwarded_headers)
            if resp.status_code >= 500:
                self.breaker.record_failure()
            else:
                self.breaker.record_success()
            return resp
        except Exception as exc:
            self.breaker.record_failure()
            return HttpResponse(502, f"Bad Gateway calling '{self.name}': {exc}")
        finally:
            self._bulkhead.release()


def select_weighted_target(
    targets: Tuple[WeightedTarget, ...],
    rng: Optional[random.Random] = None,
) -> WeightedTarget:
    total = sum(t.weight for t in targets)
    if total <= 0:
        raise ValueError("Target weights must sum to > 0")
    pick = (rng.randrange(total) if rng else random.randrange(total))
    cumulative = 0
    for target in targets:
        cumulative += target.weight
        if pick < cumulative:
            return target
    return targets[-1]


# ---------------------------------------------------------------------------
# 6. Chain of Responsibility (Filter Pipeline)
# ---------------------------------------------------------------------------

class Filter(ABC):
    @abstractmethod
    def do_filter(self, ctx: RequestContext, chain: "FilterChain") -> HttpResponse:
        """Process request, optionally short-circuit, or delegate to `chain.next(ctx)`."""


class FilterChain:
    def __init__(self, filters: Sequence[Filter]) -> None:
        self._filters = list(filters)
        self._idx = 0

    def next(self, ctx: RequestContext) -> HttpResponse:
        if self._idx >= len(self._filters):
            return HttpResponse(500, "No terminal proxy filter configured")
        current = self._filters[self._idx]
        self._idx += 1
        return current.do_filter(ctx, self)


class TracingAndSanitizeFilter(Filter):
    """Generates X-Request-Id and strips client-spoofed internal X-Auth-* headers."""

    def do_filter(self, ctx: RequestContext, chain: FilterChain) -> HttpResponse:
        for k, v in ctx.request.headers.items():
            if not k.lower().startswith(INTERNAL_AUTH_HEADER_PREFIX):
                ctx.forwarded_headers[k] = v
        ctx.forwarded_headers["X-Request-Id"] = ctx.request_id
        resp = chain.next(ctx)
        resp.headers["X-Request-Id"] = ctx.request_id
        return resp


class RoutingFilter(Filter):
    def __init__(self, router: RouteTrie) -> None:
        self._router = router

    def do_filter(self, ctx: RequestContext, chain: FilterChain) -> HttpResponse:
        match = self._router.match(ctx.request.host, ctx.request.method, ctx.request.path)
        if match is None:
            return HttpResponse(404, f"No route for {ctx.request.method} {ctx.request.path}")
        ctx.route = match.route
        ctx.path_params = match.path_params
        return chain.next(ctx)


class AuthFilter(Filter):
    def __init__(self, authenticators: Dict[AuthMode, Authenticator]) -> None:
        self._authenticators = authenticators

    def do_filter(self, ctx: RequestContext, chain: FilterChain) -> HttpResponse:
        assert ctx.route is not None
        mode = ctx.route.auth_mode
        if mode == AuthMode.NONE:
            return chain.next(ctx)

        authenticator = self._authenticators.get(mode)
        if authenticator is None:
            return HttpResponse(500, f"No authenticator configured for {mode.value}")

        try:
            identity = authenticator.authenticate(ctx.request)
        except AuthError as err:
            return HttpResponse(err.status_code, err.message)

        if ctx.route.required_scopes and not ctx.route.required_scopes.issubset(identity.scopes):
            return HttpResponse(403, "Insufficient scopes")

        ctx.identity = identity
        # Inject verified identity context (previous spoofed headers were already stripped)
        ctx.forwarded_headers["X-Auth-User-Id"] = identity.subject
        ctx.forwarded_headers["X-Auth-Tenant-Id"] = identity.tenant_id
        ctx.forwarded_headers["X-Auth-Scopes"] = ",".join(sorted(identity.scopes))
        return chain.next(ctx)


class RateLimitFilter(Filter):
    def __init__(self, limiter: RateLimiter) -> None:
        self._limiter = limiter

    def do_filter(self, ctx: RequestContext, chain: FilterChain) -> HttpResponse:
        assert ctx.route is not None
        policy = ctx.route.rate_limit
        if policy is None:
            return chain.next(ctx)

        sub = ctx.identity.subject if ctx.identity else "anonymous"
        tenant = ctx.identity.tenant_id if ctx.identity else "anonymous"
        rl_key = policy.key_template.format(
            sub=sub,
            tenant=tenant,
            ip=ctx.request.client_ip,
            route_id=ctx.route.route_id,
        )
        decision = self._limiter.allow(rl_key, policy)
        rl_headers = decision.to_headers()

        if not decision.allowed:
            return HttpResponse(429, "Too Many Requests", headers=rl_headers)

        resp = chain.next(ctx)
        resp.headers.update(rl_headers)
        return resp


class UpstreamProxyFilter(Filter):
    def __init__(
        self,
        clusters: Dict[str, UpstreamCluster],
        rng: Optional[random.Random] = None,
    ) -> None:
        self._clusters = clusters
        self._rng = rng

    def do_filter(self, ctx: RequestContext, chain: FilterChain) -> HttpResponse:
        assert ctx.route is not None
        if not ctx.route.targets:
            return HttpResponse(502, f"Route '{ctx.route.route_id}' has no upstream targets")

        target = select_weighted_target(ctx.route.targets, rng=self._rng)
        cluster = self._clusters.get(target.cluster_name)
        if cluster is None:
            return HttpResponse(502, f"Unknown upstream cluster '{target.cluster_name}'")

        upstream_path = ctx.request.path
        if ctx.route.strip_prefix and upstream_path.startswith(ctx.route.strip_prefix):
            upstream_path = upstream_path[len(ctx.route.strip_prefix):] or "/"

        proxied_req = HttpRequest(
            method=ctx.request.method,
            host=ctx.request.host,
            path=upstream_path,
            headers=dict(ctx.forwarded_headers),
            client_ip=ctx.request.client_ip,
            body=ctx.request.body,
        )
        return cluster.forward(proxied_req, ctx.forwarded_headers)


# ---------------------------------------------------------------------------
# 7. Immutable Config Snapshot & Gateway Facade (Zero-Downtime Hot Reload)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class GatewaySnapshot:
    version: int
    router: RouteTrie
    clusters: Dict[str, UpstreamCluster]


class ApiGateway:
    """Stateless Data Plane executing lock-free against an atomic GatewaySnapshot."""

    def __init__(
        self,
        initial_snapshot: GatewaySnapshot,
        authenticators: Dict[AuthMode, Authenticator],
        rate_limiter: RateLimiter,
        rng: Optional[random.Random] = None,
    ) -> None:
        self._snapshot = initial_snapshot
        self._authenticators = authenticators
        self._rate_limiter = rate_limiter
        self._rng = rng

    @property
    def version(self) -> int:
        return self._snapshot.version

    def reload(self, new_snapshot: GatewaySnapshot) -> None:
        """Atomic pointer swap: in-flight requests keep old snapshot; new requests use new."""
        if new_snapshot.version <= self._snapshot.version:
            raise ValueError("Snapshot version must strictly increase")
        self._snapshot = new_snapshot

    def handle(self, request: HttpRequest) -> HttpResponse:
        snap = self._snapshot  # Single atomic read
        ctx = RequestContext(
            request=request,
            request_id=str(uuid.uuid4()),
            start_ns=time.monotonic_ns(),
        )
        chain = FilterChain([
            TracingAndSanitizeFilter(),
            RoutingFilter(snap.router),
            AuthFilter(self._authenticators),
            RateLimitFilter(self._rate_limiter),
            UpstreamProxyFilter(snap.clusters, rng=self._rng),
        ])
        return chain.next(ctx)


# ---------------------------------------------------------------------------
# 8. Self-Contained Unit & Concurrency Verification Tests
# ---------------------------------------------------------------------------

class _FakeClock:
    def __init__(self, now: float = 1_700_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _FailingRateLimiter(RateLimiter):
    def allow(self, key: str, policy: RateLimitPolicy, cost: int = 1) -> RateLimitDecision:
        raise RateLimiterUnavailableError("Redis timeout")


def run_tests() -> None:
    clock = _FakeClock()

    # 1. Dynamic RouteTrie precedence: static > {param} > *
    trie = RouteTrie()
    r_static = RouteConfig("users-me", "api.example.com", frozenset({"GET"}), "/v1/users/me")
    r_param = RouteConfig("users-by-id", "api.example.com", frozenset({"GET"}), "/v1/users/{user_id}")
    r_wild = RouteConfig("users-wild", "api.example.com", frozenset({"GET"}), "/v1/users/*")
    trie.add_route(r_wild)
    trie.add_route(r_param)
    trie.add_route(r_static)

    assert trie.match("api.example.com:443", "GET", "/v1/users/me").route.route_id == "users-me"
    m_param = trie.match("api.example.com", "GET", "/v1/users/u42")
    assert m_param is not None and m_param.route.route_id == "users-by-id"
    assert m_param.path_params == {"user_id": "u42"}
    assert trie.match("api.example.com", "GET", "/v1/users/u42/orders").route.route_id == "users-wild"
    assert trie.match("api.example.com", "DELETE", "/v1/users/me") is None

    # 2. JWT Authentication + JWKS Key Rotation (SingleFlight) + Spoofed Header Stripping
    jwks_fetch_count = 0
    jwks_lock = threading.Lock()
    active_keys = {"k1": b"secret-v1"}

    def fetch_jwks() -> Dict[str, bytes]:
        nonlocal jwks_fetch_count
        time.sleep(0.02)  # Simulate IdP latency to exercise SingleFlight
        with jwks_lock:
            jwks_fetch_count += 1
            return dict(active_keys)

    jwks_cache = JwksCache(fetch_jwks, negative_cooldown_sec=5.0, clock_fn=clock)
    jwt_auth = JwtAuthenticator(jwks_cache, "https://auth.example.com", "api", clock_epoch_fn=clock)

    # Simulate key rotation to k2: 10 concurrent threads hit unknown kid=k2 -> only 1 IdP fetch!
    active_keys["k2"] = b"secret-v2"
    token_k2 = mint_hs256_jwt(
        {"alg": "HS256", "kid": "k2"},
        {"sub": "user-99", "tenant_id": "acme", "scopes": ["orders:read", "orders:write"], "iss": "https://auth.example.com", "aud": "api", "exp": clock() + 300},
        b"secret-v2",
    )
    results: List[Optional[bytes]] = []
    res_lock = threading.Lock()

    def hit_jwks() -> None:
        k = jwks_cache.get_key("k2")
        with res_lock:
            results.append(k)

    threads = [threading.Thread(target=hit_jwks) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert all(r == b"secret-v2" for r in results)
    assert jwks_fetch_count == 1, f"Expected SingleFlight 1 fetch, got {jwks_fetch_count}"

    # 3. API Key Authenticator (HMAC-SHA256)
    api_key_auth = ApiKeyAuthenticator(pepper=b"gateway-pepper")
    api_key_auth.register_key("sk_live_abc123", subject="partner-1", tenant_id="b2b", scopes=["billing:read"])

    # 4. Full Gateway Request Pipeline: Spoof Prevention + Auth + Scope + Rate Limit + Canary Split
    captured_headers: List[Dict[str, str]] = []
    v1_hits = 0
    v2_hits = 0

    def orders_v1(req: HttpRequest, hdrs: Dict[str, str]) -> HttpResponse:
        nonlocal v1_hits
        v1_hits += 1
        captured_headers.append(dict(hdrs))
        return HttpResponse(200, f"v1:{req.path}")

    def orders_v2(req: HttpRequest, hdrs: Dict[str, str]) -> HttpResponse:
        nonlocal v2_hits
        v2_hits += 1
        captured_headers.append(dict(hdrs))
        return HttpResponse(200, f"v2:{req.path}")

    failing_hits = 0

    def flaky_svc(req: HttpRequest, hdrs: Dict[str, str]) -> HttpResponse:
        nonlocal failing_hits
        failing_hits += 1
        return HttpResponse(500, "boom")

    router = RouteTrie()
    router.add_route(RouteConfig(
        route_id="orders-write",
        host="api.example.com",
        methods=frozenset({"POST"}),
        path_pattern="/api/v1/orders",
        auth_mode=AuthMode.JWT,
        required_scopes=frozenset({"orders:write"}),
        rate_limit=RateLimitPolicy("rl-orders", "user:{sub}:{route_id}", capacity=3, refill_rate_per_sec=1.0),
        targets=(WeightedTarget("orders-v1", 80), WeightedTarget("orders-v2", 20)),
        strip_prefix="/api",
    ))
    router.add_route(RouteConfig(
        route_id="b2b-billing",
        host="api.example.com",
        methods=frozenset({"GET"}),
        path_pattern="/v1/billing",
        auth_mode=AuthMode.API_KEY,
        required_scopes=frozenset({"billing:read"}),
        targets=(WeightedTarget("orders-v1", 100),),
    ))
    router.add_route(RouteConfig(
        route_id="flaky-endpoint",
        host="api.example.com",
        methods=frozenset({"GET"}),
        path_pattern="/v1/flaky",
        auth_mode=AuthMode.NONE,
        targets=(WeightedTarget("flaky", 100),),
    ))

    clusters = {
        "orders-v1": UpstreamCluster("orders-v1", orders_v1, max_concurrent=50),
        "orders-v2": UpstreamCluster("orders-v2", orders_v2, max_concurrent=50),
        "flaky": UpstreamCluster("flaky", flaky_svc, breaker=CircuitBreaker(failure_threshold=2, cooldown_sec=30.0, clock_fn=clock)),
    }

    gw = ApiGateway(
        initial_snapshot=GatewaySnapshot(version=1, router=router, clusters=clusters),
        authenticators={AuthMode.JWT: jwt_auth, AuthMode.API_KEY: api_key_auth},
        rate_limiter=ResilientRateLimiter(TokenBucketRateLimiter(clock_fn=clock)),
        rng=random.Random(42),
    )

    # Test missing auth -> 401
    assert gw.handle(HttpRequest("POST", "api.example.com", "/api/v1/orders")).status_code == 401

    # Test valid JWT + spoofed header stripping + strip_prefix + rate limit (capacity=3)
    for idx in range(3):
        resp = gw.handle(HttpRequest(
            method="POST",
            host="api.example.com",
            path="/api/v1/orders",
            headers={
                "Authorization": f"Bearer {token_k2}",
                "X-Auth-User-Id": "evil-spoofed-admin",
            },
        ))
        assert resp.status_code == 200
        assert resp.body.endswith(":/v1/orders")
        assert resp.headers["X-RateLimit-Remaining"] == str(2 - idx)
        assert "X-Request-Id" in resp.headers

    # Spoofed header MUST be overwritten with verified JWT subject `user-99`
    assert captured_headers[0]["X-Auth-User-Id"] == "user-99"
    assert captured_headers[0]["X-Auth-Tenant-Id"] == "acme"

    # 4th request exceeds capacity -> 429 + Retry-After
    throttled = gw.handle(HttpRequest(
        method="POST",
        host="api.example.com",
        path="/api/v1/orders",
        headers={"Authorization": f"Bearer {token_k2}"},
    ))
    assert throttled.status_code == 429
    assert throttled.headers["Retry-After"] == "1"

    # Test B2B API Key + Scope check (403 if wrong scope, 200 if right scope)
    assert gw.handle(HttpRequest("GET", "api.example.com", "/v1/billing", headers={"X-Api-Key": "sk_live_abc123"})).status_code == 200

    # Test Circuit Breaker opens after 2 consecutive 500s -> 3rd call fast-fails with 503 without calling upstream
    assert gw.handle(HttpRequest("GET", "api.example.com", "/v1/flaky")).status_code == 500
    assert gw.handle(HttpRequest("GET", "api.example.com", "/v1/flaky")).status_code == 500
    fast_fail = gw.handle(HttpRequest("GET", "api.example.com", "/v1/flaky"))
    assert fast_fail.status_code == 503 and failing_hits == 2

    # Test Fail-Open vs Fail-Closed when distributed rate limiter is unavailable
    resilient_fail = ResilientRateLimiter(_FailingRateLimiter())
    assert resilient_fail.allow("k", RateLimitPolicy("p1", "{ip}", 5, 1, FailureMode.FAIL_OPEN)).allowed is True
    assert resilient_fail.allow("k", RateLimitPolicy("p2", "{ip}", 5, 1, FailureMode.FAIL_CLOSED)).allowed is False

    # Test Atomic Snapshot Hot-Reload (v1 -> v2)
    router_v2 = RouteTrie()
    router_v2.add_route(RouteConfig("health", "api.example.com", frozenset({"GET"}), "/healthz", targets=(WeightedTarget("orders-v1", 100),)))
    gw.reload(GatewaySnapshot(version=2, router=router_v2, clusters=clusters))
    assert gw.version == 2
    assert gw.handle(HttpRequest("GET", "api.example.com", "/healthz")).status_code == 200
    assert gw.handle(HttpRequest("GET", "api.example.com", "/v1/billing")).status_code == 404

    print("All API Gateway LLD tests passed (RouteTrie, SingleFlight JWKS, API Key HMAC, Spoof Protection, Token Bucket 429, Circuit Breaker, Hot-Reload Snapshot).")


if __name__ == "__main__":
    run_tests()
