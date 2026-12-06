"""Low-Level Design (LLD) reference implementation for a Centralized Authentication System
(OAuth 2.1, OIDC, SSO, JWKS Rotation, Refresh Token Rotation & Federation).

Covers the core interview pillars using Python stdlib only:
1. OAuth 2.1 Authorization Code + PKCE (`S256`) & OIDC Tokens:
   - Strict `S256` PKCE challenge verification and single-use auth code consumption.
   - Issues signed Access JWT (`aud`, `scope`, `roles`, `jti`, `tenant_id`),
     OIDC ID Token (`nonce`, `at_hash`, `auth_time`), and opaque Refresh Token.
2. JWKS Key Ring & SingleFlight Verification Cache:
   - `ACTIVE` / `RETIRING` / `REVOKED` key lifecycle (`kid`) for zero-downtime rotation.
   - `SingleFlightJWKSCache` coalesces concurrent `kid`-miss refreshes + negative-cache cooldown.
3. Refresh Token Rotation with Reuse-Detection Family Revocation:
   - Tokens stored strictly as `HMAC-SHA256` hashes with `family_id` & `generation`.
   - Replaying any already-rotated token immediately revokes the entire token family.
4. Cross-App SSO, Global Logout & Enterprise Federation:
   - `SSOSessionManager` enables seamless login across multiple Relying Parties (RPs)
     and propagates Back-Channel Logout + `revoked_before` timestamps on logout.
   - `FederatedIdPMapper` handles external SAML/OIDC assertions with replay protection,
     JIT user provisioning, and group-to-role mapping.
5. Security Hardening:
   - `HMAC-SHA256` client secret hashing + constant-time `hmac.compare_digest`.
   - Brute-force login rate limiter with exponential backoff.
   - `ScopeAuthorizer` enforcing JWT claims, `jti`/`revoked_before` revocations, and scopes/RBAC.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, FrozenSet, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Utilities: Deterministic Clock & Base64URL / JWT Helpers
# ---------------------------------------------------------------------------


class Clock:
    """Injectable clock for deterministic expiration & rotation tests."""

    def __init__(self, initial_time: Optional[float] = None) -> None:
        self._now = initial_time if initial_time is not None else time.time()
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, seconds: float) -> float:
        with self._lock:
            self._now += seconds
            return self._now


def b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def b64url_decode(data: str) -> bytes:
    padding = "=" * ((4 - len(data) % 4) % 4)
    return base64.urlsafe_b64decode((data + padding).encode("ascii"))


def compute_at_hash(access_token: str) -> str:
    """OIDC Core 1.0 Section 3.1.3.6: left-most 128 bits of SHA-256(access_token)."""
    digest = hashlib.sha256(access_token.encode("ascii")).digest()
    return b64url_encode(digest[:16])


def hash_secret(pepper: bytes, raw_secret: str) -> str:
    return hmac.new(pepper, raw_secret.encode("utf-8"), hashlib.sha256).hexdigest()


# ---------------------------------------------------------------------------
# 2. Domain Errors
# ---------------------------------------------------------------------------


class AuthError(Exception):
    def __init__(self, error_code: str, description: str, status_code: int = 400) -> None:
        super().__init__(f"{error_code}: {description}")
        self.error_code = error_code
        self.description = description
        self.status_code = status_code


class RefreshTokenReuseError(AuthError):
    def __init__(self, description: str = "Refresh token reuse detected; family revoked") -> None:
        super().__init__("invalid_grant", description, status_code=400)


class RateLimitError(AuthError):
    def __init__(self, retry_after_sec: int) -> None:
        super().__init__(
            "too_many_requests",
            f"Too many failed login attempts; retry in {retry_after_sec}s",
            status_code=429,
        )
        self.retry_after_sec = retry_after_sec


# ---------------------------------------------------------------------------
# 3. JWKS Key Ring & SingleFlight Verifier Cache
# ---------------------------------------------------------------------------


class KeyStatus(Enum):
    ACTIVE = "ACTIVE"       # Used for signing new tokens and verifying existing ones
    RETIRING = "RETIRING"   # Verify-only during key rotation drain window
    REVOKED = "REVOKED"     # Removed from JWKS; rejected immediately


@dataclass
class SigningKey:
    kid: str
    alg: str
    secret_material: bytes
    status: KeyStatus
    created_at: float

    def to_public_jwk(self) -> Dict[str, str]:
        """Serialize public descriptor for `/.well-known/jwks.json`.

        Note: Production systems use asymmetric ES256/RS256 public keys here so
        Resource Servers never receive signing secrets. In this stdlib-only LLD,
        we include base64url-encoded verification material so the simulated
        Resource Server can run standalone HMAC-SHA256 signature verification.
        """
        return {
            "kid": self.kid,
            "kty": "oct",
            "alg": self.alg,
            "use": "sig",
            "status": self.status.value,
            "k": b64url_encode(self.secret_material),
        }


class JWKSKeyRing:
    """Manages key generation, rotation (`ACTIVE -> RETIRING -> REVOKED`), and JWT signing."""

    def __init__(self, clock: Clock, alg: str = "HS256") -> None:
        self._clock = clock
        self._alg = alg
        self._lock = threading.RLock()
        self._keys: Dict[str, SigningKey] = {}
        self._active_kid: Optional[str] = None
        self.rotate_key()

    @property
    def active_kid(self) -> str:
        with self._lock:
            assert self._active_kid is not None
            return self._active_kid

    def rotate_key(self) -> SigningKey:
        with self._lock:
            if self._active_kid and self._active_kid in self._keys:
                self._keys[self._active_kid].status = KeyStatus.RETIRING
            kid = f"key_{len(self._keys) + 1}_{secrets.token_hex(4)}"
            new_key = SigningKey(
                kid=kid,
                alg=self._alg,
                secret_material=secrets.token_bytes(32),
                status=KeyStatus.ACTIVE,
                created_at=self._clock.now(),
            )
            self._keys[kid] = new_key
            self._active_kid = kid
            return new_key

    def retire_key(self, kid: str) -> None:
        with self._lock:
            if kid in self._keys:
                if kid == self._active_kid:
                    raise ValueError("Cannot revoke currently active signing key; rotate first")
                self._keys[kid].status = KeyStatus.REVOKED

    def get_public_jwks(self) -> Dict[str, List[Dict[str, str]]]:
        with self._lock:
            return {
                "keys": [
                    k.to_public_jwk()
                    for k in self._keys.values()
                    if k.status in (KeyStatus.ACTIVE, KeyStatus.RETIRING)
                ]
            }

    def sign_jwt(self, claims: Dict[str, object]) -> str:
        with self._lock:
            assert self._active_kid is not None
            key = self._keys[self._active_kid]
            header = {"alg": key.alg, "typ": "JWT", "kid": key.kid}
            h_b64 = b64url_encode(json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8"))
            p_b64 = b64url_encode(json.dumps(claims, separators=(",", ":"), sort_keys=True).encode("utf-8"))
            signing_input = f"{h_b64}.{p_b64}".encode("ascii")
            sig = hmac.new(key.secret_material, signing_input, hashlib.sha256).digest()
            return f"{h_b64}.{p_b64}.{b64url_encode(sig)}"


class SingleFlightJWKSCache:
    """Resource-server local JWKS cache with SingleFlight coalescing & negative cooldown."""

    def __init__(
        self,
        fetch_jwks_fn: Callable[[], Dict[str, List[Dict[str, str]]]],
        clock: Clock,
        negative_cooldown_sec: float = 5.0,
    ) -> None:
        self._fetch_jwks_fn = fetch_jwks_fn
        self._clock = clock
        self._negative_cooldown_sec = negative_cooldown_sec
        self._lock = threading.Lock()
        self._keys: Dict[str, Dict[str, str]] = {}
        self._last_refresh_at: float = -1e9
        self._in_flight_event: Optional[threading.Event] = None
        self.fetch_count: int = 0

    def get_key(self, kid: str) -> Optional[Dict[str, str]]:
        with self._lock:
            if kid in self._keys:
                return self._keys[kid]

            now = self._clock.now()
            # Negative-cache cooldown prevents unknown-kid DDoS from hammering IdP
            if (now - self._last_refresh_at) < self._negative_cooldown_sec and self._in_flight_event is None:
                return None

            if self._in_flight_event is not None:
                event = self._in_flight_event
                is_leader = False
            else:
                event = threading.Event()
                self._in_flight_event = event
                is_leader = True

        if not is_leader:
            event.wait(timeout=5.0)
            with self._lock:
                return self._keys.get(kid)

        # Leader performs the single network call outside the cache lock
        try:
            jwks_doc = self._fetch_jwks_fn()
            new_keys = {entry["kid"]: entry for entry in jwks_doc.get("keys", [])}
            with self._lock:
                self._keys = new_keys
                self._last_refresh_at = self._clock.now()
                self.fetch_count += 1
                return self._keys.get(kid)
        finally:
            with self._lock:
                self._in_flight_event = None
                event.set()


# ---------------------------------------------------------------------------
# 4. PKCE, Client Registry, User Store, Rate Limiter & Revocation Store
# ---------------------------------------------------------------------------


class PKCEValidator:
    @staticmethod
    def compute_s256_challenge(code_verifier: str) -> str:
        digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
        return b64url_encode(digest)

    @staticmethod
    def verify(code_verifier: str, code_challenge: str, method: str) -> bool:
        if method != "S256":
            return False
        if not (43 <= len(code_verifier) <= 128):
            return False
        expected = PKCEValidator.compute_s256_challenge(code_verifier)
        return hmac.compare_digest(expected, code_challenge)


@dataclass(frozen=True)
class OAuthClient:
    client_id: str
    client_name: str
    redirect_uris: FrozenSet[str]
    allowed_scopes: FrozenSet[str]
    is_public: bool
    secret_hash: Optional[str] = None  # HMAC-SHA256(pepper, secret) for confidential clients


class ClientRegistry:
    def __init__(self, secret_pepper: bytes) -> None:
        self._pepper = secret_pepper
        self._clients: Dict[str, OAuthClient] = {}

    def register_client(
        self,
        client_id: str,
        client_name: str,
        redirect_uris: Set[str],
        allowed_scopes: Set[str],
        is_public: bool = True,
        raw_secret: Optional[str] = None,
    ) -> OAuthClient:
        if not is_public and not raw_secret:
            raise ValueError("Confidential client must have a client_secret")
        secret_hash = hash_secret(self._pepper, raw_secret) if raw_secret else None
        client = OAuthClient(
            client_id=client_id,
            client_name=client_name,
            redirect_uris=frozenset(redirect_uris),
            allowed_scopes=frozenset(allowed_scopes),
            is_public=is_public,
            secret_hash=secret_hash,
        )
        self._clients[client_id] = client
        return client

    def get(self, client_id: str) -> OAuthClient:
        client = self._clients.get(client_id)
        if not client:
            raise AuthError("invalid_client", f"Unknown client_id '{client_id}'", status_code=401)
        return client

    def verify_confidential_secret(self, client: OAuthClient, raw_secret: Optional[str]) -> None:
        if client.is_public:
            return
        if not raw_secret or not client.secret_hash:
            raise AuthError("invalid_client", "Missing client_secret", status_code=401)
        candidate_hash = hash_secret(self._pepper, raw_secret)
        if not hmac.compare_digest(candidate_hash, client.secret_hash):
            raise AuthError("invalid_client", "Invalid client_secret", status_code=401)


@dataclass
class UserAccount:
    user_id: str
    email: str
    tenant_id: str
    password_hash: Optional[str]  # None for federated-only accounts
    roles: Set[str] = field(default_factory=set)
    federated_links: Dict[str, str] = field(default_factory=dict)  # provider_id -> external_sub


class UserStore:
    def __init__(self, password_pepper: bytes) -> None:
        self._pepper = password_pepper
        self._by_id: Dict[str, UserAccount] = {}
        self._by_email: Dict[str, UserAccount] = {}
        self._by_federation: Dict[Tuple[str, str], str] = {}  # (provider_id, ext_sub) -> user_id
        self._lock = threading.RLock()

    def create_user(
        self,
        email: str,
        tenant_id: str,
        password: Optional[str] = None,
        roles: Optional[Set[str]] = None,
    ) -> UserAccount:
        with self._lock:
            norm_email = email.lower().strip()
            if norm_email in self._by_email:
                raise ValueError(f"User '{norm_email}' already exists")
            user = UserAccount(
                user_id=f"usr_{secrets.token_hex(6)}",
                email=norm_email,
                tenant_id=tenant_id,
                password_hash=self._hash_password(password) if password else None,
                roles=set(roles or {"member"}),
            )
            self._by_id[user.user_id] = user
            self._by_email[norm_email] = user
            return user

    def _hash_password(self, password: str) -> str:
        # Production: Argon2id. Stdlib reference: PBKDF2-HMAC-SHA256 with random salt.
        salt = secrets.token_bytes(16)
        dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt + self._pepper, 10000)
        return f"{b64url_encode(salt)}${b64url_encode(dk)}"

    def verify_password(self, email: str, password: str) -> Optional[UserAccount]:
        norm_email = email.lower().strip()
        with self._lock:
            user = self._by_email.get(norm_email)
        if not user or not user.password_hash:
            # Constant-time dummy work to prevent email-enumeration timing side channel
            hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), self._pepper, 10000)
            return None
        salt_b64, expected_b64 = user.password_hash.split("$", 1)
        dk = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), b64url_decode(salt_b64) + self._pepper, 10000
        )
        if hmac.compare_digest(b64url_encode(dk), expected_b64):
            return user
        return None

    def get_by_id(self, user_id: str) -> Optional[UserAccount]:
        with self._lock:
            return self._by_id.get(user_id)

    def get_or_provision_federated(
        self,
        provider_id: str,
        external_sub: str,
        email: str,
        tenant_id: str,
        mapped_roles: Set[str],
    ) -> UserAccount:
        with self._lock:
            key = (provider_id, external_sub)
            user_id = self._by_federation.get(key)
            if user_id and user_id in self._by_id:
                user = self._by_id[user_id]
                user.roles = set(mapped_roles)
                return user

            norm_email = email.lower().strip()
            user = self._by_email.get(norm_email)
            if user is None:
                user = UserAccount(
                    user_id=f"usr_{secrets.token_hex(6)}",
                    email=norm_email,
                    tenant_id=tenant_id,
                    password_hash=None,
                    roles=set(mapped_roles),
                )
                self._by_id[user.user_id] = user
                self._by_email[norm_email] = user
            else:
                user.roles.update(mapped_roles)
            user.federated_links[provider_id] = external_sub
            self._by_federation[key] = user.user_id
            return user


class LoginRateLimiter:
    """Protects /login against brute-force & credential stuffing with exponential backoff."""

    def __init__(self, clock: Clock, max_failures: int = 3, base_lockout_sec: int = 10) -> None:
        self._clock = clock
        self._max_failures = max_failures
        self._base_lockout_sec = base_lockout_sec
        self._failures: Dict[str, Tuple[int, float]] = {}  # key -> (count, locked_until)
        self._lock = threading.Lock()

    def check_allowed(self, client_ip: str, email: str) -> None:
        now = self._clock.now()
        with self._lock:
            for key in (f"ip:{client_ip}", f"acct:{email.lower().strip()}"):
                count, locked_until = self._failures.get(key, (0, 0.0))
                if locked_until > now:
                    raise RateLimitError(int(locked_until - now) + 1)

    def record_failure(self, client_ip: str, email: str) -> None:
        now = self._clock.now()
        with self._lock:
            for key in (f"ip:{client_ip}", f"acct:{email.lower().strip()}"):
                count, _ = self._failures.get(key, (0, 0.0))
                count += 1
                locked_until = 0.0
                if count >= self._max_failures:
                    exponent = min(count - self._max_failures, 6)
                    locked_until = now + self._base_lockout_sec * (2 ** exponent)
                self._failures[key] = (count, locked_until)

    def reset_account(self, email: str) -> None:
        with self._lock:
            self._failures.pop(f"acct:{email.lower().strip()}", None)


class RevocationStore:
    """Tracks revoked `jti`s and per-user `revoked_before` timestamps."""

    def __init__(self, clock: Clock) -> None:
        self._clock = clock
        self._revoked_jtis: Dict[str, float] = {}      # jti -> exp
        self._revoked_before: Dict[str, float] = {}    # user_id -> cutoff iat
        self._lock = threading.RLock()

    def revoke_jti(self, jti: str, exp: float) -> None:
        with self._lock:
            self._revoked_jtis[jti] = exp

    def revoke_all_for_user(self, user_id: str) -> None:
        with self._lock:
            self._revoked_before[user_id] = self._clock.now()

    def is_revoked(self, jti: str, user_id: str, iat: float) -> bool:
        now = self._clock.now()
        with self._lock:
            # Opportunistic cleanup of expired jtis
            expired = [k for k, exp in self._revoked_jtis.items() if exp < now]
            for k in expired:
                del self._revoked_jtis[k]

            if jti in self._revoked_jtis:
                return True
            cutoff = self._revoked_before.get(user_id)
            if cutoff is not None and iat <= cutoff:
                return True
            return False


# ---------------------------------------------------------------------------
# 5. Auth Code Store, Refresh Token Manager (Family Tracking) & SSO Manager
# ---------------------------------------------------------------------------


@dataclass
class AuthCodeRecord:
    code: str
    client_id: str
    user_id: str
    tenant_id: str
    redirect_uri: str
    scopes: FrozenSet[str]
    code_challenge: str
    code_challenge_method: str
    nonce: Optional[str]
    auth_time: float
    sso_session_id: Optional[str]
    expires_at: float
    used: bool = False
    issued_family_id: Optional[str] = None


class AuthCodeStore:
    def __init__(self, clock: Clock, ttl_sec: float = 60.0) -> None:
        self._clock = clock
        self._ttl_sec = ttl_sec
        self._codes: Dict[str, AuthCodeRecord] = {}
        self._lock = threading.Lock()

    def create(
        self,
        client_id: str,
        user_id: str,
        tenant_id: str,
        redirect_uri: str,
        scopes: FrozenSet[str],
        code_challenge: str,
        code_challenge_method: str,
        nonce: Optional[str],
        auth_time: float,
        sso_session_id: Optional[str],
    ) -> AuthCodeRecord:
        code = secrets.token_urlsafe(24)
        rec = AuthCodeRecord(
            code=code,
            client_id=client_id,
            user_id=user_id,
            tenant_id=tenant_id,
            redirect_uri=redirect_uri,
            scopes=scopes,
            code_challenge=code_challenge,
            code_challenge_method=code_challenge_method,
            nonce=nonce,
            auth_time=auth_time,
            sso_session_id=sso_session_id,
            expires_at=self._clock.now() + self._ttl_sec,
        )
        with self._lock:
            self._codes[code] = rec
        return rec

    def consume(self, code: str, client_id: str, redirect_uri: str) -> Tuple[AuthCodeRecord, bool]:
        """Atomically consume code. Returns `(record, replay_detected)`."""
        with self._lock:
            rec = self._codes.get(code)
            if not rec:
                raise AuthError("invalid_grant", "Unknown authorization code")
            if rec.used:
                return rec, True
            if rec.expires_at < self._clock.now():
                raise AuthError("invalid_grant", "Authorization code expired")
            if rec.client_id != client_id or rec.redirect_uri != redirect_uri:
                raise AuthError("invalid_grant", "Authorization code client/redirect_uri mismatch")
            rec.used = True
            return rec, False

    def attach_family(self, code: str, family_id: str) -> None:
        with self._lock:
            if code in self._codes:
                self._codes[code].issued_family_id = family_id


@dataclass
class RefreshFamily:
    family_id: str
    user_id: str
    client_id: str
    tenant_id: str
    scopes: FrozenSet[str]
    current_generation: int = 1
    revoked: bool = False


@dataclass
class RefreshTokenRecord:
    token_hash: str
    family_id: str
    generation: int
    expires_at: float
    used: bool = False


@dataclass
class RotateResult:
    new_raw_token: str
    family_id: str
    user_id: str
    client_id: str
    tenant_id: str
    scopes: FrozenSet[str]


class RefreshTokenManager:
    """Implements Refresh Token Rotation with automatic family-wide revocation on reuse."""

    def __init__(self, token_pepper: bytes, clock: Clock, ttl_sec: float = 86400.0 * 14) -> None:
        self._pepper = token_pepper
        self._clock = clock
        self._ttl_sec = ttl_sec
        self._lock = threading.Lock()
        self._families: Dict[str, RefreshFamily] = {}
        self._records: Dict[str, RefreshTokenRecord] = {}  # token_hash -> record
        self.reuse_alerts: List[str] = []

    def issue_family(
        self,
        user_id: str,
        client_id: str,
        tenant_id: str,
        scopes: FrozenSet[str],
    ) -> Tuple[str, str]:
        with self._lock:
            family_id = f"fam_{secrets.token_hex(6)}"
            family = RefreshFamily(
                family_id=family_id,
                user_id=user_id,
                client_id=client_id,
                tenant_id=tenant_id,
                scopes=scopes,
                current_generation=1,
            )
            self._families[family_id] = family
            raw_token = self._mint_token_locked(family_id, generation=1)
            return raw_token, family_id

    def _mint_token_locked(self, family_id: str, generation: int) -> str:
        raw_token = f"rt_{secrets.token_urlsafe(32)}"
        token_hash = hash_secret(self._pepper, raw_token)
        self._records[token_hash] = RefreshTokenRecord(
            token_hash=token_hash,
            family_id=family_id,
            generation=generation,
            expires_at=self._clock.now() + self._ttl_sec,
        )
        return raw_token

    def rotate(self, raw_token: str, client_id: str) -> RotateResult:
        token_hash = hash_secret(self._pepper, raw_token)
        with self._lock:
            rec = self._records.get(token_hash)
            if not rec:
                raise AuthError("invalid_grant", "Unknown refresh token")
            family = self._families[rec.family_id]
            if family.client_id != client_id:
                raise AuthError("invalid_grant", "Refresh token does not belong to client")
            if family.revoked:
                raise RefreshTokenReuseError("Refresh token family is revoked")
            if rec.used or rec.generation != family.current_generation:
                # Reuse attack detected: revoke the entire family immediately
                family.revoked = True
                self.reuse_alerts.append(family.family_id)
                raise RefreshTokenReuseError(
                    f"Refresh token reuse detected on family '{family.family_id}'; entire family revoked"
                )
            if rec.expires_at < self._clock.now():
                raise AuthError("invalid_grant", "Refresh token expired")

            rec.used = True
            family.current_generation += 1
            new_raw = self._mint_token_locked(family.family_id, family.current_generation)
            return RotateResult(
                new_raw_token=new_raw,
                family_id=family.family_id,
                user_id=family.user_id,
                client_id=family.client_id,
                tenant_id=family.tenant_id,
                scopes=family.scopes,
            )

    def revoke_family(self, family_id: str) -> None:
        with self._lock:
            if family_id in self._families:
                self._families[family_id].revoked = True

    def revoke_by_token(self, raw_token: str) -> Optional[str]:
        token_hash = hash_secret(self._pepper, raw_token)
        with self._lock:
            rec = self._records.get(token_hash)
            if not rec:
                return None
            self._families[rec.family_id].revoked = True
            return rec.family_id

    def is_family_revoked(self, family_id: str) -> bool:
        with self._lock:
            fam = self._families.get(family_id)
            return fam is None or fam.revoked


@dataclass
class SSOSession:
    session_id: str
    user_id: str
    tenant_id: str
    auth_time: float
    expires_at: float
    participating_clients: Set[str] = field(default_factory=set)
    refresh_families: Set[str] = field(default_factory=set)
    revoked: bool = False


class SSOSessionManager:
    """Manages central IdP SSO sessions across multiple Relying Parties."""

    def __init__(self, clock: Clock, session_ttl_sec: float = 86400.0) -> None:
        self._clock = clock
        self._session_ttl_sec = session_ttl_sec
        self._sessions: Dict[str, SSOSession] = {}
        self._lock = threading.RLock()

    def create_session(self, user_id: str, tenant_id: str) -> SSOSession:
        now = self._clock.now()
        session = SSOSession(
            session_id=f"sso_{secrets.token_urlsafe(24)}",
            user_id=user_id,
            tenant_id=tenant_id,
            auth_time=now,
            expires_at=now + self._session_ttl_sec,
        )
        with self._lock:
            self._sessions[session.session_id] = session
        return session

    def get_active_session(self, session_id: Optional[str]) -> Optional[SSOSession]:
        if not session_id:
            return None
        with self._lock:
            sess = self._sessions.get(session_id)
            if not sess or sess.revoked or sess.expires_at < self._clock.now():
                return None
            return sess

    def attach_rp(self, session_id: str, client_id: str, family_id: Optional[str] = None) -> None:
        with self._lock:
            sess = self._sessions.get(session_id)
            if sess and not sess.revoked:
                sess.participating_clients.add(client_id)
                if family_id:
                    sess.refresh_families.add(family_id)

    def revoke_session(self, session_id: str) -> Optional[SSOSession]:
        with self._lock:
            sess = self._sessions.get(session_id)
            if not sess:
                return None
            sess.revoked = True
            return sess


# ---------------------------------------------------------------------------
# 6. Enterprise Federation Mapper (SAML 2.0 / External OIDC)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FederatedIdPConfig:
    provider_id: str
    protocol: str  # "SAML2" | "OIDC"
    issuer: str
    expected_audience: str
    tenant_id: str
    allowed_domains: FrozenSet[str]
    group_role_map: Dict[str, FrozenSet[str]]


@dataclass(frozen=True)
class FederatedAssertion:
    assertion_id: str
    issuer: str
    audience: str
    external_sub: str
    email: str
    groups: Tuple[str, ...]
    not_before: float
    not_on_or_after: float


class FederatedIdPMapper:
    """Validates external SAML/OIDC assertions, prevents replay, and JIT-provisions users."""

    def __init__(self, user_store: UserStore, clock: Clock) -> None:
        self._user_store = user_store
        self._clock = clock
        self._providers: Dict[str, FederatedIdPConfig] = {}
        self._used_assertions: Set[Tuple[str, str]] = set()
        self._lock = threading.Lock()

    def register_provider(self, config: FederatedIdPConfig) -> None:
        self._providers[config.provider_id] = config

    def authenticate_assertion(self, provider_id: str, assertion: FederatedAssertion) -> UserAccount:
        cfg = self._providers.get(provider_id)
        if not cfg:
            raise AuthError("invalid_request", f"Unknown federated provider '{provider_id}'")
        now = self._clock.now()
        if assertion.issuer != cfg.issuer or assertion.audience != cfg.expected_audience:
            raise AuthError("invalid_grant", "Federated assertion issuer/audience mismatch", 401)
        if not (assertion.not_before <= now < assertion.not_on_or_after):
            raise AuthError("invalid_grant", "Federated assertion expired or not yet valid", 401)

        domain = assertion.email.lower().split("@")[-1]
        if domain not in cfg.allowed_domains:
            raise AuthError("access_denied", f"Email domain '{domain}' not permitted for {provider_id}", 403)

        with self._lock:
            replay_key = (provider_id, assertion.assertion_id)
            if replay_key in self._used_assertions:
                raise AuthError("invalid_grant", "Federated assertion replay detected", 401)
            self._used_assertions.add(replay_key)

        mapped_roles: Set[str] = {"member"}
        for grp in assertion.groups:
            mapped_roles.update(cfg.group_role_map.get(grp, ()))

        return self._user_store.get_or_provision_federated(
            provider_id=provider_id,
            external_sub=assertion.external_sub,
            email=assertion.email,
            tenant_id=cfg.tenant_id,
            mapped_roles=mapped_roles,
        )


# ---------------------------------------------------------------------------
# 7. Authorization Server (OAuth 2.1 / OIDC / SSO / Back-Channel Logout)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AuthorizeRequest:
    client_id: str
    redirect_uri: str
    scope: str
    code_challenge: str
    code_challenge_method: str = "S256"
    state: str = ""
    nonce: Optional[str] = None
    sso_session_id: Optional[str] = None
    prompt: Optional[str] = None  # None | "none" | "login"


@dataclass(frozen=True)
class AuthorizeResponse:
    code: str
    state: str
    sso_session_id: str
    used_silent_sso: bool


@dataclass(frozen=True)
class TokenRequest:
    grant_type: str  # "authorization_code" | "refresh_token" | "client_credentials"
    client_id: str
    client_secret: Optional[str] = None
    code: Optional[str] = None
    redirect_uri: Optional[str] = None
    code_verifier: Optional[str] = None
    refresh_token: Optional[str] = None
    scope: Optional[str] = None


@dataclass(frozen=True)
class TokenResponse:
    access_token: str
    token_type: str
    expires_in: int
    refresh_token: Optional[str] = None
    id_token: Optional[str] = None
    scope: str = ""


class AuthorizationServer:
    def __init__(
        self,
        issuer: str,
        api_audience: str,
        clock: Clock,
        jwks: JWKSKeyRing,
        clients: ClientRegistry,
        users: UserStore,
        auth_codes: AuthCodeStore,
        refresh_mgr: RefreshTokenManager,
        sso_mgr: SSOSessionManager,
        revocations: RevocationStore,
        rate_limiter: LoginRateLimiter,
        federation: FederatedIdPMapper,
        access_ttl_sec: int = 600,
    ) -> None:
        self.issuer = issuer
        self.api_audience = api_audience
        self._clock = clock
        self._jwks = jwks
        self._clients = clients
        self._users = users
        self._auth_codes = auth_codes
        self._refresh_mgr = refresh_mgr
        self._sso_mgr = sso_mgr
        self._revocations = revocations
        self._rate_limiter = rate_limiter
        self._federation = federation
        self._access_ttl_sec = access_ttl_sec
        self.backchannel_logout_log: List[Tuple[str, str]] = []  # (client_id, logout_token)

    def login_with_password(self, email: str, password: str, client_ip: str = "127.0.0.1") -> SSOSession:
        self._rate_limiter.check_allowed(client_ip, email)
        user = self._users.verify_password(email, password)
        if not user:
            self._rate_limiter.record_failure(client_ip, email)
            raise AuthError("access_denied", "Invalid credentials", status_code=401)
        self._rate_limiter.reset_account(email)
        return self._sso_mgr.create_session(user.user_id, user.tenant_id)

    def login_with_federation(self, provider_id: str, assertion: FederatedAssertion) -> SSOSession:
        user = self._federation.authenticate_assertion(provider_id, assertion)
        return self._sso_mgr.create_session(user.user_id, user.tenant_id)

    def authorize(self, req: AuthorizeRequest) -> AuthorizeResponse:
        client = self._clients.get(req.client_id)
        if req.redirect_uri not in client.redirect_uris:
            raise AuthError("invalid_request", "Unregistered redirect_uri")
        if req.code_challenge_method != "S256" or not req.code_challenge:
            raise AuthError("invalid_request", "PKCE S256 code_challenge is required")

        requested_scopes = frozenset(s for s in req.scope.split() if s)
        if not requested_scopes.issubset(client.allowed_scopes):
            raise AuthError("invalid_scope", "Requested scope not allowed for client")

        sess = self._sso_mgr.get_active_session(req.sso_session_id)
        if req.prompt == "login" or sess is None:
            raise AuthError("login_required", "Interactive authentication required", status_code=401)

        code_rec = self._auth_codes.create(
            client_id=client.client_id,
            user_id=sess.user_id,
            tenant_id=sess.tenant_id,
            redirect_uri=req.redirect_uri,
            scopes=requested_scopes,
            code_challenge=req.code_challenge,
            code_challenge_method=req.code_challenge_method,
            nonce=req.nonce,
            auth_time=sess.auth_time,
            sso_session_id=sess.session_id,
        )
        self._sso_mgr.attach_rp(sess.session_id, client.client_id)
        return AuthorizeResponse(
            code=code_rec.code,
            state=req.state,
            sso_session_id=sess.session_id,
            used_silent_sso=True,
        )

    def exchange_token(self, req: TokenRequest) -> TokenResponse:
        client = self._clients.get(req.client_id)
        self._clients.verify_confidential_secret(client, req.client_secret)

        if req.grant_type == "authorization_code":
            return self._handle_auth_code_grant(client, req)
        if req.grant_type == "refresh_token":
            return self._handle_refresh_grant(client, req)
        if req.grant_type == "client_credentials":
            return self._handle_client_credentials_grant(client, req)
        raise AuthError("unsupported_grant_type", f"Unsupported grant_type '{req.grant_type}'")

    def _handle_auth_code_grant(self, client: OAuthClient, req: TokenRequest) -> TokenResponse:
        if not req.code or not req.redirect_uri or not req.code_verifier:
            raise AuthError("invalid_request", "code, redirect_uri, and code_verifier are required")

        code_rec, replay_detected = self._auth_codes.consume(req.code, client.client_id, req.redirect_uri)
        if replay_detected:
            if code_rec.issued_family_id:
                self._refresh_mgr.revoke_family(code_rec.issued_family_id)
            raise AuthError("invalid_grant", "Authorization code replay detected; associated tokens revoked")

        if not PKCEValidator.verify(req.code_verifier, code_rec.code_challenge, code_rec.code_challenge_method):
            raise AuthError("invalid_grant", "PKCE verification failed")

        user = self._users.get_by_id(code_rec.user_id)
        if not user:
            raise AuthError("invalid_grant", "User no longer exists")

        refresh_raw, family_id = self._refresh_mgr.issue_family(
            user_id=user.user_id,
            client_id=client.client_id,
            tenant_id=user.tenant_id,
            scopes=code_rec.scopes,
        )
        self._auth_codes.attach_family(code_rec.code, family_id)
        if code_rec.sso_session_id:
            self._sso_mgr.attach_rp(code_rec.sso_session_id, client.client_id, family_id)

        access_jwt = self._mint_access_jwt(
            sub=user.user_id,
            azp=client.client_id,
            tenant_id=user.tenant_id,
            scopes=code_rec.scopes,
            roles=sorted(user.roles),
        )
        id_token = None
        if "openid" in code_rec.scopes:
            id_token = self._mint_id_token(
                user=user,
                client_id=client.client_id,
                nonce=code_rec.nonce,
                auth_time=code_rec.auth_time,
                access_token=access_jwt,
            )
        return TokenResponse(
            access_token=access_jwt,
            token_type="Bearer",
            expires_in=self._access_ttl_sec,
            refresh_token=refresh_raw,
            id_token=id_token,
            scope=" ".join(sorted(code_rec.scopes)),
        )

    def _handle_refresh_grant(self, client: OAuthClient, req: TokenRequest) -> TokenResponse:
        if not req.refresh_token:
            raise AuthError("invalid_request", "refresh_token is required")
        rotated = self._refresh_mgr.rotate(req.refresh_token, client.client_id)
        user = self._users.get_by_id(rotated.user_id)
        if not user:
            raise AuthError("invalid_grant", "User no longer exists")
        access_jwt = self._mint_access_jwt(
            sub=user.user_id,
            azp=client.client_id,
            tenant_id=rotated.tenant_id,
            scopes=rotated.scopes,
            roles=sorted(user.roles),
        )
        return TokenResponse(
            access_token=access_jwt,
            token_type="Bearer",
            expires_in=self._access_ttl_sec,
            refresh_token=rotated.new_raw_token,
            scope=" ".join(sorted(rotated.scopes)),
        )

    def _handle_client_credentials_grant(self, client: OAuthClient, req: TokenRequest) -> TokenResponse:
        if client.is_public:
            raise AuthError("unauthorized_client", "Public clients cannot use client_credentials")
        req_scopes = frozenset((req.scope or "").split()) if req.scope else client.allowed_scopes
        if not req_scopes.issubset(client.allowed_scopes):
            raise AuthError("invalid_scope", "Requested scope not allowed for client")
        access_jwt = self._mint_access_jwt(
            sub=f"client:{client.client_id}",
            azp=client.client_id,
            tenant_id="system",
            scopes=req_scopes,
            roles=["service"],
        )
        return TokenResponse(
            access_token=access_jwt,
            token_type="Bearer",
            expires_in=self._access_ttl_sec,
            scope=" ".join(sorted(req_scopes)),
        )

    def _mint_access_jwt(
        self,
        sub: str,
        azp: str,
        tenant_id: str,
        scopes: FrozenSet[str],
        roles: List[str],
    ) -> str:
        now = int(self._clock.now())
        claims = {
            "iss": self.issuer,
            "sub": sub,
            "aud": self.api_audience,
            "azp": azp,
            "tenant_id": tenant_id,
            "scope": " ".join(sorted(scopes)),
            "roles": roles,
            "iat": now,
            "exp": now + self._access_ttl_sec,
            "jti": f"jti_{secrets.token_hex(8)}",
        }
        return self._jwks.sign_jwt(claims)

    def _mint_id_token(
        self,
        user: UserAccount,
        client_id: str,
        nonce: Optional[str],
        auth_time: float,
        access_token: str,
    ) -> str:
        now = int(self._clock.now())
        claims: Dict[str, object] = {
            "iss": self.issuer,
            "sub": user.user_id,
            "aud": client_id,
            "email": user.email,
            "tenant_id": user.tenant_id,
            "roles": sorted(user.roles),
            "auth_time": int(auth_time),
            "iat": now,
            "exp": now + self._access_ttl_sec,
            "at_hash": compute_at_hash(access_token),
        }
        if nonce is not None:
            claims["nonce"] = nonce
        return self._jwks.sign_jwt(claims)

    def revoke_refresh_token(self, raw_refresh_token: str) -> None:
        self._refresh_mgr.revoke_by_token(raw_refresh_token)

    def global_logout(self, sso_session_id: str) -> None:
        sess = self._sso_mgr.revoke_session(sso_session_id)
        if not sess:
            return
        for fam_id in sess.refresh_families:
            self._refresh_mgr.revoke_family(fam_id)
        self._revocations.revoke_all_for_user(sess.user_id)
        now = int(self._clock.now())
        for rp_client_id in sorted(sess.participating_clients):
            logout_token = self._jwks.sign_jwt(
                {
                    "iss": self.issuer,
                    "sub": sess.user_id,
                    "aud": rp_client_id,
                    "sid": sess.session_id,
                    "iat": now,
                    "jti": f"bcl_{secrets.token_hex(6)}",
                    "events": {"http://schemas.openid.net/event/backchannel-logout": {}},
                }
            )
            self.backchannel_logout_log.append((rp_client_id, logout_token))


# ---------------------------------------------------------------------------
# 8. Resource Server / Gateway Local JWT Verifier & RBAC Guard
# ---------------------------------------------------------------------------


class ScopeAuthorizer:
    """Zero-hop local JWT verifier + RBAC/scope & revocation guard."""

    def __init__(
        self,
        expected_issuer: str,
        expected_audience: str,
        jwks_cache: SingleFlightJWKSCache,
        revocations: RevocationStore,
        clock: Clock,
        clock_skew_sec: float = 30.0,
    ) -> None:
        self._issuer = expected_issuer
        self._audience = expected_audience
        self._jwks_cache = jwks_cache
        self._revocations = revocations
        self._clock = clock
        self._skew = clock_skew_sec

    def verify_and_authorize(
        self,
        bearer_jwt: str,
        required_scopes: Optional[Set[str]] = None,
        required_roles: Optional[Set[str]] = None,
        check_revocation: bool = True,
    ) -> Dict[str, object]:
        parts = bearer_jwt.split(".")
        if len(parts) != 3:
            raise AuthError("invalid_token", "Malformed JWT", status_code=401)
        h_b64, p_b64, s_b64 = parts

        try:
            header = json.loads(b64url_decode(h_b64).decode("utf-8"))
            claims = json.loads(b64url_decode(p_b64).decode("utf-8"))
            signature = b64url_decode(s_b64)
        except Exception as exc:
            raise AuthError("invalid_token", f"Invalid JWT encoding: {exc}", status_code=401) from exc

        kid = header.get("kid")
        if not kid:
            raise AuthError("invalid_token", "Missing kid header", status_code=401)

        jwk = self._jwks_cache.get_key(kid)
        if not jwk:
            raise AuthError("invalid_token", f"Unknown or revoked signing key '{kid}'", status_code=401)

        secret = b64url_decode(jwk["k"])
        expected_sig = hmac.new(secret, f"{h_b64}.{p_b64}".encode("ascii"), hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected_sig):
            raise AuthError("invalid_token", "Invalid JWT signature", status_code=401)

        now = self._clock.now()
        if claims.get("iss") != self._issuer or claims.get("aud") != self._audience:
            raise AuthError("invalid_token", "Issuer or audience mismatch", status_code=401)
        if float(claims.get("exp", 0)) + self._skew < now:
            raise AuthError("invalid_token", "Access token expired", status_code=401)

        if check_revocation:
            jti = str(claims.get("jti", ""))
            sub = str(claims.get("sub", ""))
            iat = float(claims.get("iat", 0))
            if self._revocations.is_revoked(jti, sub, iat):
                raise AuthError("invalid_token", "Token has been revoked", status_code=401)

        token_scopes = set(str(claims.get("scope", "")).split())
        if required_scopes and not required_scopes.issubset(token_scopes):
            raise AuthError("insufficient_scope", "Missing required OAuth scopes", status_code=403)

        token_roles = set(claims.get("roles", []))
        if required_roles and not required_roles.issubset(token_roles):
            raise AuthError("forbidden", "Missing required RBAC roles", status_code=403)

        return claims


# ---------------------------------------------------------------------------
# 9. Comprehensive Test Suite
# ---------------------------------------------------------------------------


def _build_test_harness() -> Tuple[
    Clock,
    JWKSKeyRing,
    SingleFlightJWKSCache,
    ClientRegistry,
    UserStore,
    RefreshTokenManager,
    FederatedIdPMapper,
    RevocationStore,
    AuthorizationServer,
    ScopeAuthorizer,
]:
    clock = Clock(initial_time=1_700_000_000.0)
    jwks = JWKSKeyRing(clock=clock)
    jwks_cache = SingleFlightJWKSCache(fetch_jwks_fn=jwks.get_public_jwks, clock=clock, negative_cooldown_sec=5.0)
    clients = ClientRegistry(secret_pepper=b"client-pepper-32bytes")
    users = UserStore(password_pepper=b"password-pepper-32bytes")
    auth_codes = AuthCodeStore(clock=clock, ttl_sec=60.0)
    refresh_mgr = RefreshTokenManager(token_pepper=b"refresh-pepper-32bytes", clock=clock)
    sso_mgr = SSOSessionManager(clock=clock)
    revocations = RevocationStore(clock=clock)
    rate_limiter = LoginRateLimiter(clock=clock, max_failures=3, base_lockout_sec=10)
    federation = FederatedIdPMapper(user_store=users, clock=clock)

    auth_server = AuthorizationServer(
        issuer="https://auth.example.com",
        api_audience="https://api.example.com",
        clock=clock,
        jwks=jwks,
        clients=clients,
        users=users,
        auth_codes=auth_codes,
        refresh_mgr=refresh_mgr,
        sso_mgr=sso_mgr,
        revocations=revocations,
        rate_limiter=rate_limiter,
        federation=federation,
        access_ttl_sec=600,
    )
    authorizer = ScopeAuthorizer(
        expected_issuer="https://auth.example.com",
        expected_audience="https://api.example.com",
        jwks_cache=jwks_cache,
        revocations=revocations,
        clock=clock,
    )
    return clock, jwks, jwks_cache, clients, users, refresh_mgr, federation, revocations, auth_server, authorizer


def run_tests() -> None:
    print("Running Centralized Auth System LLD tests...")

    (
        clock,
        jwks,
        jwks_cache,
        clients,
        users,
        refresh_mgr,
        federation,
        revocations,
        auth_server,
        authorizer,
    ) = _build_test_harness()

    clients.register_client(
        client_id="app-billing",
        client_name="Billing SPA",
        redirect_uris={"https://billing.example.com/callback"},
        allowed_scopes={"openid", "profile", "orders:read", "orders:write"},
        is_public=True,
    )
    clients.register_client(
        client_id="app-analytics",
        client_name="Analytics Confidential App",
        redirect_uris={"https://analytics.example.com/callback"},
        allowed_scopes={"openid", "orders:read"},
        is_public=False,
        raw_secret="analytics-super-secret",
    )
    alice = users.create_user("alice@acme.com", tenant_id="ten_acme", password="CorrectHorseBatteryStaple!", roles={"billing_admin"})

    # 1. Auth Code + PKCE (S256) + OIDC ID Token & Access JWT
    sess = auth_server.login_with_password("alice@acme.com", "CorrectHorseBatteryStaple!", client_ip="10.0.0.5")
    verifier = "v" * 50
    challenge = PKCEValidator.compute_s256_challenge(verifier)
    auth_resp = auth_server.authorize(
        AuthorizeRequest(
            client_id="app-billing",
            redirect_uri="https://billing.example.com/callback",
            scope="openid orders:read orders:write",
            code_challenge=challenge,
            code_challenge_method="S256",
            state="xyz",
            nonce="nonce-123",
            sso_session_id=sess.session_id,
        )
    )
    tok = auth_server.exchange_token(
        TokenRequest(
            grant_type="authorization_code",
            client_id="app-billing",
            code=auth_resp.code,
            redirect_uri="https://billing.example.com/callback",
            code_verifier=verifier,
        )
    )
    assert tok.id_token is not None and tok.refresh_token is not None
    claims = authorizer.verify_and_authorize(tok.access_token, required_scopes={"orders:write"}, required_roles={"billing_admin"})
    assert claims["sub"] == alice.user_id
    assert claims["tenant_id"] == "ten_acme"

    # Verify OIDC ID token nonce & at_hash
    id_payload = json.loads(b64url_decode(tok.id_token.split(".")[1]).decode("utf-8"))
    assert id_payload["nonce"] == "nonce-123"
    assert id_payload["at_hash"] == compute_at_hash(tok.access_token)

    # 2. PKCE Tampering & Auth Code Replay Rejection
    auth_resp2 = auth_server.authorize(
        AuthorizeRequest(
            client_id="app-billing",
            redirect_uri="https://billing.example.com/callback",
            scope="openid orders:read",
            code_challenge=challenge,
            sso_session_id=sess.session_id,
        )
    )
    try:
        auth_server.exchange_token(
            TokenRequest(
                grant_type="authorization_code",
                client_id="app-billing",
                code=auth_resp2.code,
                redirect_uri="https://billing.example.com/callback",
                code_verifier="wrong" + "x" * 45,
            )
        )
        raise AssertionError("Expected PKCE failure")
    except AuthError as err:
        assert err.error_code == "invalid_grant"

    # Replaying the already-consumed auth_resp.code triggers replay protection & revokes its refresh family
    try:
        auth_server.exchange_token(
            TokenRequest(
                grant_type="authorization_code",
                client_id="app-billing",
                code=auth_resp.code,
                redirect_uri="https://billing.example.com/callback",
                code_verifier=verifier,
            )
        )
        raise AssertionError("Expected code replay error")
    except AuthError as err:
        assert "replay" in err.description.lower()

    # 3. Cross-App Silent SSO (Billing -> Analytics without re-login) + Confidential Client Secret Check
    verifier_b = "b" * 50
    sso_resp = auth_server.authorize(
        AuthorizeRequest(
            client_id="app-analytics",
            redirect_uri="https://analytics.example.com/callback",
            scope="openid orders:read",
            code_challenge=PKCEValidator.compute_s256_challenge(verifier_b),
            sso_session_id=sess.session_id,
            prompt="none",
        )
    )
    assert sso_resp.used_silent_sso is True

    # Wrong client_secret must be rejected
    try:
        auth_server.exchange_token(
            TokenRequest(
                grant_type="authorization_code",
                client_id="app-analytics",
                client_secret="bad-secret",
                code=sso_resp.code,
                redirect_uri="https://analytics.example.com/callback",
                code_verifier=verifier_b,
            )
        )
        raise AssertionError("Expected invalid_client")
    except AuthError as err:
        assert err.error_code == "invalid_client"

    # Re-authorize for valid secret exchange
    sso_resp2 = auth_server.authorize(
        AuthorizeRequest(
            client_id="app-analytics",
            redirect_uri="https://analytics.example.com/callback",
            scope="openid orders:read",
            code_challenge=PKCEValidator.compute_s256_challenge(verifier_b),
            sso_session_id=sess.session_id,
        )
    )
    tok_analytics = auth_server.exchange_token(
        TokenRequest(
            grant_type="authorization_code",
            client_id="app-analytics",
            client_secret="analytics-super-secret",
            code=sso_resp2.code,
            redirect_uri="https://analytics.example.com/callback",
            code_verifier=verifier_b,
        )
    )
    assert tok_analytics.refresh_token is not None

    # 4. Refresh Token Rotation + Reuse Attack Detection
    rt_gen1 = tok_analytics.refresh_token
    rot1 = auth_server.exchange_token(
        TokenRequest(
            grant_type="refresh_token",
            client_id="app-analytics",
            client_secret="analytics-super-secret",
            refresh_token=rt_gen1,
        )
    )
    assert rot1.refresh_token is not None and rot1.refresh_token != rt_gen1

    # Attacker replays rt_gen1 -> triggers family-wide revocation!
    try:
        auth_server.exchange_token(
            TokenRequest(
                grant_type="refresh_token",
                client_id="app-analytics",
                client_secret="analytics-super-secret",
                refresh_token=rt_gen1,
            )
        )
        raise AssertionError("Expected RefreshTokenReuseError")
    except RefreshTokenReuseError:
        pass

    # Legitimate user's rot1.refresh_token (gen2) is now ALSO revoked!
    try:
        auth_server.exchange_token(
            TokenRequest(
                grant_type="refresh_token",
                client_id="app-analytics",
                client_secret="analytics-super-secret",
                refresh_token=rot1.refresh_token,
            )
        )
        raise AssertionError("Expected family revocation after reuse attack")
    except RefreshTokenReuseError:
        pass
    assert len(refresh_mgr.reuse_alerts) == 1

    # 5. JWKS Key Rotation + SingleFlight Concurrent Cache Refresh + Negative Cooldown
    old_fetches = jwks_cache.fetch_count
    jwks.rotate_key()
    # Mint a fresh token signed by the new ACTIVE key
    m2m_tok = auth_server.exchange_token(
        TokenRequest(
            grant_type="client_credentials",
            client_id="app-analytics",
            client_secret="analytics-super-secret",
            scope="orders:read",
        )
    )
    # 10 concurrent threads verifying the new kid should coalesce into exactly 1 JWKS fetch
    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(
            pool.map(
                lambda _: authorizer.verify_and_authorize(
                    m2m_tok.access_token, required_scopes={"orders:read"}, check_revocation=False
                ),
                range(10),
            )
        )
    assert len(results) == 10
    assert jwks_cache.fetch_count == old_fetches + 1

    # Negative-cache cooldown prevents unknown-kid probes from hitting JWKS endpoint
    bad_jwt = m2m_tok.access_token
    h_bad = b64url_encode(json.dumps({"alg": "HS256", "typ": "JWT", "kid": "bogus_kid"}).encode())
    forged_header_jwt = f"{h_bad}.{bad_jwt.split('.')[1]}.{bad_jwt.split('.')[2]}"
    for _ in range(5):
        try:
            authorizer.verify_and_authorize(forged_header_jwt)
            raise AssertionError("Expected unknown kid rejection")
        except AuthError as err:
            assert err.error_code == "invalid_token"
    assert jwks_cache.fetch_count == old_fetches + 1  # Cooldown blocked redundant fetches!

    # 6. Global Logout revokes SSO session, triggers Back-Channel Logout & revokes active JWTs
    clock.advance(1.0)
    auth_server.global_logout(sess.session_id)
    assert len(auth_server.backchannel_logout_log) >= 2
    try:
        authorizer.verify_and_authorize(tok_analytics.access_token)
        raise AssertionError("Expected token revocation after global logout")
    except AuthError as err:
        assert "revoked" in err.description.lower()

    # 7. RBAC / Scope Denial
    try:
        authorizer.verify_and_authorize(m2m_tok.access_token, required_scopes={"orders:write"}, check_revocation=False)
        raise AssertionError("Expected 403 insufficient_scope")
    except AuthError as err:
        assert err.status_code == 403

    # 8. Federated IdP (SAML 2.0) JIT Provisioning & Replay Protection
    federation.register_provider(
        FederatedIdPConfig(
            provider_id="okta-acme",
            protocol="SAML2",
            issuer="https://acme.okta.com",
            expected_audience="https://auth.example.com/saml",
            tenant_id="ten_acme",
            allowed_domains=frozenset({"acme.com"}),
            group_role_map={"Okta-SecOps": frozenset({"security_admin"})},
        )
    )
    now = clock.now()
    saml_assertion = FederatedAssertion(
        assertion_id="saml_id_999",
        issuer="https://acme.okta.com",
        audience="https://auth.example.com/saml",
        external_sub="okta_user_42",
        email="bob@acme.com",
        groups=("Okta-SecOps",),
        not_before=now - 10,
        not_on_or_after=now + 300,
    )
    fed_sess = auth_server.login_with_federation("okta-acme", saml_assertion)
    bob = users.get_by_id(fed_sess.user_id)
    assert bob is not None and "security_admin" in bob.roles

    try:
        auth_server.login_with_federation("okta-acme", saml_assertion)
        raise AssertionError("Expected SAML assertion replay rejection")
    except AuthError as err:
        assert "replay" in err.description.lower()

    # 9. Brute-Force Login Rate Limiter
    for _ in range(3):
        try:
            auth_server.login_with_password("alice@acme.com", "wrong-pw", client_ip="203.0.113.9")
        except AuthError:
            pass
    try:
        auth_server.login_with_password("alice@acme.com", "CorrectHorseBatteryStaple!", client_ip="203.0.113.9")
        raise AssertionError("Expected brute-force lockout")
    except RateLimitError as err:
        assert err.status_code == 429

    print("All Centralized Auth System LLD tests passed!")


if __name__ == "__main__":
    run_tests()
