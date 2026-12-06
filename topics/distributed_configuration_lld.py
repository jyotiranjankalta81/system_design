"""Low-Level Design (LLD) reference implementation for a Distributed Configuration
System supporting Immutable Versioning, Dynamic Watch Updates, Hierarchical Scopes,
Progressive Canary Rollouts, Instant Monotonic Rollback, and Client Resilience.

Demonstrates:
- 3-Layer `ConfigValidator` chain:
  - `SchemaValidator` (type checks, required keys, min/max bounds)
  - `PolicyValidator` (semantic cross-field invariants)
  - `CompositeValidator`
- `VersionedConfigStore` (CP Control Plane):
  - Optimistic Concurrency Control (CAS via `expected_base_version`)
  - Request Idempotency (`idempotency_key` deduplication)
  - Immutable `ConfigVersion` snapshots with canonical SHA-256 `etag`
  - Monotonic Rollback (`v5 -> v6` copying `v4`, never decrementing versions)
  - Hierarchical Scope Resolution (`global < region < env < service < cluster < instance`)
    with deterministic deep-merge & effective `etag`
- `RevisionLog`:
  - Monotonic `global_revision` event log with bounded retention and
    `CompactedRevisionError` detection to trigger full-snapshot resync
- `RolloutController`:
  - Deterministic `blake2b` canary bucketing (`0..99`) + tag selector matching
  - Staged progression (`1% -> 10% -> 50% -> 100%`)
  - Health-gated automated rollback (`CRASH_QUARANTINED` / error threshold)
- `WatchBroker` (AP Data Plane Fan-Out):
  - Multiplexed per-client `WatchSession` subscriptions
  - Incremental revision replay, RFC 7396 JSON Merge Patch delta vs. full snapshot,
    `ETag` deduplication (skip no-op updates for unaffected scopes), and `RESET_REQUIRED`
- `ConfigClientSDK` & `LKGFileStore`:
  - Lock-free RCU immutable `ClientSnapshot` pointer swap
  - Atomic Last-Known-Good (LKG) disk persistence (`write-temp -> fsync -> os.replace`)
  - Control-plane outage survival (boot & steady-state from LKG)
  - Poison-pill crash-loop quarantine (refuses re-applying a crash-inducing version)
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
import tempfile
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# 1. Exceptions & Helpers
# ---------------------------------------------------------------------------

class ConfigSystemError(Exception):
    """Base error for the distributed configuration system."""


class ConfigValidationError(ConfigSystemError):
    """Raised when a config fails schema or semantic policy validation."""


class ConcurrentModificationError(ConfigSystemError):
    """Raised on CAS mismatch (`expected_base_version != head_version`)."""


class VersionNotFoundError(ConfigSystemError):
    """Raised when a referenced config version or scope does not exist."""


class CompactedRevisionError(ConfigSystemError):
    """Raised when a client's `last_seen_revision` is older than log retention."""


def canonical_json(data: Dict[str, Any]) -> str:
    """Deterministic JSON serialization for hashing and comparison."""
    return json.dumps(data, sort_keys=True, separators=(",", ":"))


def compute_etag(data: Dict[str, Any]) -> str:
    """Compute SHA-256 ETag of a canonicalized config dictionary."""
    return hashlib.sha256(canonical_json(data).encode("utf-8")).hexdigest()


def deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge `override` onto `base` without mutating inputs."""
    result = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(result.get(k), dict):
            result[k] = deep_merge(result[k], v)
        elif v is None:
            result.pop(k, None)
        else:
            result[k] = copy.deepcopy(v)
    return result


def compute_merge_patch(old: Dict[str, Any], new: Dict[str, Any]) -> Dict[str, Any]:
    """Generate an RFC 7396 JSON Merge Patch from `old` to `new`."""
    patch: Dict[str, Any] = {}
    for k in old:
        if k not in new:
            patch[k] = None
    for k, new_val in new.items():
        if k not in old:
            patch[k] = copy.deepcopy(new_val)
        else:
            old_val = old[k]
            if isinstance(old_val, dict) and isinstance(new_val, dict):
                sub_patch = compute_merge_patch(old_val, new_val)
                if sub_patch:
                    patch[k] = sub_patch
            elif old_val != new_val:
                patch[k] = copy.deepcopy(new_val)
    return patch


# ---------------------------------------------------------------------------
# 2. Validation Pipeline (Schema + Semantic Policy)
# ---------------------------------------------------------------------------

class ConfigValidator(ABC):
    """Interface for synchronous config validation before commit."""

    @abstractmethod
    def validate(self, namespace: str, key: str, payload: Dict[str, Any]) -> None:
        """Raise `ConfigValidationError` if `payload` is invalid."""


@dataclass(frozen=True)
class FieldRule:
    expected_type: type
    required: bool = False
    min_val: Optional[float] = None
    max_val: Optional[float] = None


class SchemaValidator(ConfigValidator):
    """Layer 1: Validates types, required fields, and numeric bounds."""

    def __init__(self, rules_by_target: Optional[Dict[Tuple[str, str], Dict[str, FieldRule]]] = None) -> None:
        self._rules = rules_by_target or {}

    def register_schema(self, namespace: str, key: str, rules: Dict[str, FieldRule]) -> None:
        self._rules[(namespace, key)] = rules

    def validate(self, namespace: str, key: str, payload: Dict[str, Any]) -> None:
        rules = self._rules.get((namespace, key))
        if not rules:
            return
        for field_name, rule in rules.items():
            if field_name not in payload:
                if rule.required:
                    raise ConfigValidationError(f"Missing required field '{field_name}' for {namespace}/{key}")
                continue
            val = payload[field_name]
            # Note: bool is a subclass of int in Python; guard explicitly.
            if rule.expected_type is int and isinstance(val, bool):
                raise ConfigValidationError(f"Field '{field_name}' must be int, got bool")
            if not isinstance(val, rule.expected_type):
                raise ConfigValidationError(
                    f"Field '{field_name}' expected {rule.expected_type.__name__}, got {type(val).__name__}"
                )
            if rule.min_val is not None and val < rule.min_val:
                raise ConfigValidationError(f"Field '{field_name}'={val} < min {rule.min_val}")
            if rule.max_val is not None and val > rule.max_val:
                raise ConfigValidationError(f"Field '{field_name}'={val} > max {rule.max_val}")


class PolicyValidator(ConfigValidator):
    """Layer 2: Validates cross-field semantic invariants (OPA-style rules)."""

    def __init__(self) -> None:
        self._policies: Dict[Tuple[str, str], List[Callable[[Dict[str, Any]], Optional[str]]]] = {}

    def register_policy(
        self,
        namespace: str,
        key: str,
        rule_fn: Callable[[Dict[str, Any]], Optional[str]],
    ) -> None:
        """`rule_fn(payload)` returns None if valid, or an error string if invalid."""
        self._policies.setdefault((namespace, key), []).append(rule_fn)

    def validate(self, namespace: str, key: str, payload: Dict[str, Any]) -> None:
        for fn in self._policies.get((namespace, key), []):
            err = fn(payload)
            if err:
                raise ConfigValidationError(f"Policy violation for {namespace}/{key}: {err}")


class CompositeValidator(ConfigValidator):
    """Runs multiple validators in sequence."""

    def __init__(self, validators: Optional[List[ConfigValidator]] = None) -> None:
        self._validators = validators or []

    def add(self, validator: ConfigValidator) -> None:
        self._validators.append(validator)

    def validate(self, namespace: str, key: str, payload: Dict[str, Any]) -> None:
        for validator in self._validators:
            validator.validate(namespace, key, payload)


# ---------------------------------------------------------------------------
# 3. Domain Models (Scopes, Versions, Revisions, Rollouts)
# ---------------------------------------------------------------------------

SCOPE_PRECEDENCE: Tuple[str, ...] = ("global", "region", "env", "service", "cluster", "instance")


@dataclass(frozen=True)
class ScopeSelector:
    """Hierarchical scope target for a published configuration."""
    level: str = "global"   # One of SCOPE_PRECEDENCE
    value: str = "default"  # e.g. "us-east", "prod", "checkout-svc", "inst-42"

    def __post_init__(self) -> None:
        if self.level not in SCOPE_PRECEDENCE:
            raise ValueError(f"Invalid scope level '{self.level}'; must be in {SCOPE_PRECEDENCE}")

    @property
    def precedence(self) -> int:
        return SCOPE_PRECEDENCE.index(self.level)

    @property
    def scope_key(self) -> str:
        return f"{self.level}:{self.value}"


@dataclass(frozen=True)
class ClientContext:
    """Runtime identity & attributes of a connected microservice instance."""
    instance_id: str
    region: str = "default"
    env: str = "default"
    service: str = "default"
    cluster: str = "default"
    labels: Dict[str, str] = field(default_factory=dict)

    def matches_scope(self, scope: ScopeSelector) -> bool:
        if scope.level == "global":
            return True
        if scope.level == "region":
            return self.region == scope.value
        if scope.level == "env":
            return self.env == scope.value
        if scope.level == "service":
            return self.service == scope.value
        if scope.level == "cluster":
            return self.cluster == scope.value
        if scope.level == "instance":
            return self.instance_id == scope.value
        return False


@dataclass(frozen=True)
class ConfigVersion:
    """Immutable snapshot of one published version of a scoped config."""
    namespace: str
    key: str
    scope: ScopeSelector
    version: int
    global_revision: int
    payload: Dict[str, Any]
    etag: str
    author: str
    commit_message: str
    created_at_ms: int
    parent_version: Optional[int] = None
    rollback_of_version: Optional[int] = None


@dataclass(frozen=True)
class ResolvedConfig:
    """Effective merged configuration for a specific `ClientContext`."""
    namespace: str
    key: str
    payload: Dict[str, Any]
    etag: str
    effective_version: int  # Highest contributing version across matched scopes
    global_revision: int


@dataclass(frozen=True)
class RevisionEvent:
    """Append-only entry in the global revision log."""
    global_revision: int
    namespace: str
    key: str
    scope: ScopeSelector
    version: int
    op_type: str  # "PUBLISH" | "ROLLBACK" | "ROLLOUT_STAGE"
    timestamp_ms: int


class RevisionLog:
    """Bounded Raft-like revision history supporting incremental replay & compaction."""

    def __init__(self, max_retained: int = 1_000) -> None:
        self._max_retained = max_retained
        self._next_revision = 1
        self._oldest_revision = 1
        self._events: Deque[RevisionEvent] = deque()

    @property
    def current_revision(self) -> int:
        return self._next_revision - 1

    @property
    def oldest_retained_revision(self) -> int:
        return self._oldest_revision

    def append(
        self,
        namespace: str,
        key: str,
        scope: ScopeSelector,
        version: int,
        op_type: str,
        timestamp_ms: int,
    ) -> RevisionEvent:
        rev = self._next_revision
        self._next_revision += 1
        event = RevisionEvent(
            global_revision=rev,
            namespace=namespace,
            key=key,
            scope=scope,
            version=version,
            op_type=op_type,
            timestamp_ms=timestamp_ms,
        )
        self._events.append(event)
        while len(self._events) > self._max_retained:
            evicted = self._events.popleft()
            self._oldest_revision = evicted.global_revision + 1
        return event

    def since(self, last_seen_revision: int) -> List[RevisionEvent]:
        """Return events strictly after `last_seen_revision`, or raise `CompactedRevisionError`."""
        if last_seen_revision == 0 and self._oldest_revision == 1:
            return list(self._events)
        if last_seen_revision < self._oldest_revision - 1:
            raise CompactedRevisionError(
                f"Client revision {last_seen_revision} compacted (oldest retained={self._oldest_revision})"
            )
        return [ev for ev in self._events if ev.global_revision > last_seen_revision]


# ---------------------------------------------------------------------------
# 4. Progressive Rollout Controller (Canary Bucketing + Auto-Rollback)
# ---------------------------------------------------------------------------

class RolloutStatus(Enum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    ROLLED_BACK = "ROLLED_BACK"


@dataclass(frozen=True)
class RolloutStage:
    percentage: int  # 0..100
    required_labels: Dict[str, str] = field(default_factory=dict)


@dataclass
class RolloutPolicy:
    rollout_id: str
    namespace: str
    key: str
    scope: ScopeSelector
    baseline_version: int
    target_version: int
    stages: List[RolloutStage]
    current_stage_idx: int = 0
    status: RolloutStatus = RolloutStatus.IN_PROGRESS
    error_threshold: int = 1
    reported_errors: int = 0
    unhealthy_instances: Set[str] = field(default_factory=set)

    @property
    def current_stage(self) -> RolloutStage:
        return self.stages[self.current_stage_idx]


class RolloutController:
    """Deterministic canary bucketing and automated health-gated rollback."""

    def __init__(self) -> None:
        self._rollouts: Dict[str, RolloutPolicy] = {}
        # Active rollout lookup by (namespace, key, scope_key)
        self._active_by_target: Dict[Tuple[str, str, str], str] = {}

    @staticmethod
    def canary_bucket(namespace: str, key: str, rollout_id: str, instance_id: str) -> int:
        raw = f"{namespace}:{key}:{rollout_id}:{instance_id}".encode("utf-8")
        digest = hashlib.blake2b(raw, digest_size=8).digest()
        return int.from_bytes(digest, "big") % 100

    def create_rollout(
        self,
        rollout_id: str,
        namespace: str,
        key: str,
        scope: ScopeSelector,
        baseline_version: int,
        target_version: int,
        stages: List[RolloutStage],
        error_threshold: int = 1,
    ) -> RolloutPolicy:
        if not stages:
            raise ValueError("Rollout must define at least one stage")
        for st in stages:
            if not (0 <= st.percentage <= 100):
                raise ValueError(f"Stage percentage must be 0..100, got {st.percentage}")
        policy = RolloutPolicy(
            rollout_id=rollout_id,
            namespace=namespace,
            key=key,
            scope=scope,
            baseline_version=baseline_version,
            target_version=target_version,
            stages=stages,
            error_threshold=error_threshold,
        )
        self._rollouts[rollout_id] = policy
        self._active_by_target[(namespace, key, scope.scope_key)] = rollout_id
        return policy

    def get_active_rollout(self, namespace: str, key: str, scope: ScopeSelector) -> Optional[RolloutPolicy]:
        rid = self._active_by_target.get((namespace, key, scope.scope_key))
        if not rid:
            return None
        policy = self._rollouts.get(rid)
        if policy and policy.status == RolloutStatus.IN_PROGRESS:
            return policy
        return None

    def resolve_version_for_client(
        self,
        namespace: str,
        key: str,
        scope: ScopeSelector,
        client_ctx: ClientContext,
        head_version: int,
    ) -> int:
        policy = self.get_active_rollout(namespace, key, scope)
        if not policy:
            return head_version

        stage = policy.current_stage
        # Label selector cohort (e.g. canary=true)
        if stage.required_labels:
            matches_labels = all(
                client_ctx.labels.get(k) == v for k, v in stage.required_labels.items()
            )
            if matches_labels:
                return policy.target_version

        bucket = self.canary_bucket(namespace, key, policy.rollout_id, client_ctx.instance_id)
        return policy.target_version if bucket < stage.percentage else policy.baseline_version

    def advance_stage(self, rollout_id: str) -> RolloutPolicy:
        policy = self._rollouts[rollout_id]
        if policy.status != RolloutStatus.IN_PROGRESS:
            return policy
        if policy.current_stage_idx + 1 < len(policy.stages):
            policy.current_stage_idx += 1
        if policy.current_stage.percentage >= 100 and policy.current_stage_idx == len(policy.stages) - 1:
            policy.status = RolloutStatus.COMPLETED
            self._active_by_target.pop((policy.namespace, policy.key, policy.scope.scope_key), None)
        return policy

    def mark_rolled_back(self, rollout_id: str) -> RolloutPolicy:
        policy = self._rollouts[rollout_id]
        policy.status = RolloutStatus.ROLLED_BACK
        self._active_by_target.pop((policy.namespace, policy.key, policy.scope.scope_key), None)
        return policy

    def get_rollout(self, rollout_id: str) -> RolloutPolicy:
        return self._rollouts[rollout_id]


# ---------------------------------------------------------------------------
# 5. Versioned Config Store (CP Control Plane)
# ---------------------------------------------------------------------------

class VersionedConfigStore:
    """Thread-safe Raft-modeled Control Plane for config versions, CAS, scopes, and rollouts."""

    def __init__(
        self,
        validator: Optional[CompositeValidator] = None,
        max_retained_revisions: int = 1_000,
    ) -> None:
        self._lock = threading.RLock()
        self._validator = validator or CompositeValidator()
        self._rev_log = RevisionLog(max_retained=max_retained_revisions)
        self._rollouts = RolloutController()

        # (namespace, key, scope_key) -> { version_int: ConfigVersion }
        self._versions: Dict[Tuple[str, str, str], Dict[int, ConfigVersion]] = {}
        # (namespace, key, scope_key) -> head_version_int
        self._heads: Dict[Tuple[str, str, str], int] = {}
        # (namespace, key) -> set of ScopeSelector present
        self._scopes_for_key: Dict[Tuple[str, str], Set[ScopeSelector]] = {}
        # idempotency_key -> ConfigVersion
        self._idempotency_cache: Dict[str, ConfigVersion] = {}
        # Listeners notified on every committed revision (CDC stream to WatchBroker)
        self._cdc_listeners: List[Callable[[RevisionEvent], None]] = []

    @property
    def revision_log(self) -> RevisionLog:
        return self._rev_log

    @property
    def rollout_controller(self) -> RolloutController:
        return self._rollouts

    def add_cdc_listener(self, callback: Callable[[RevisionEvent], None]) -> None:
        with self._lock:
            self._cdc_listeners.append(callback)

    def _emit_cdc(self, event: RevisionEvent) -> None:
        listeners = list(self._cdc_listeners)
        for cb in listeners:
            cb(event)

    def publish(
        self,
        namespace: str,
        key: str,
        payload: Dict[str, Any],
        author: str,
        commit_message: str,
        scope: Optional[ScopeSelector] = None,
        expected_base_version: Optional[int] = None,
        idempotency_key: Optional[str] = None,
        activate_immediately: bool = True,
    ) -> ConfigVersion:
        """Validate, check CAS, create an immutable ConfigVersion, and append to RevisionLog."""
        scope = scope or ScopeSelector("global", "default")
        payload_copy = copy.deepcopy(payload)

        # 1. Synchronous 3-layer validation before acquiring/mutating committed state
        self._validator.validate(namespace, key, payload_copy)

        with self._lock:
            if idempotency_key and idempotency_key in self._idempotency_cache:
                return self._idempotency_cache[idempotency_key]

            target = (namespace, key, scope.scope_key)
            existing_versions = self._versions.setdefault(target, {})
            current_max = max(existing_versions.keys(), default=0)
            current_head = self._heads.get(target, 0)

            if expected_base_version is not None and current_max != expected_base_version:
                raise ConcurrentModificationError(
                    f"CAS mismatch for {namespace}/{key} [{scope.scope_key}]: "
                    f"expected base version {expected_base_version}, actual latest is {current_max}"
                )

            new_version_num = current_max + 1
            now_ms = time.monotonic_ns() // 1_000_000
            event = self._rev_log.append(
                namespace=namespace,
                key=key,
                scope=scope,
                version=new_version_num,
                op_type="PUBLISH",
                timestamp_ms=now_ms,
            )

            ver = ConfigVersion(
                namespace=namespace,
                key=key,
                scope=scope,
                version=new_version_num,
                global_revision=event.global_revision,
                payload=payload_copy,
                etag=compute_etag(payload_copy),
                author=author,
                commit_message=commit_message,
                created_at_ms=now_ms,
                parent_version=current_head if current_head > 0 else None,
            )
            existing_versions[new_version_num] = ver
            self._scopes_for_key.setdefault((namespace, key), set()).add(scope)

            if activate_immediately:
                self._heads[target] = new_version_num

            if idempotency_key:
                self._idempotency_cache[idempotency_key] = ver

        if activate_immediately:
            self._emit_cdc(event)
        return ver

    def start_rollout(
        self,
        rollout_id: str,
        namespace: str,
        key: str,
        target_version: int,
        stages: List[RolloutStage],
        scope: Optional[ScopeSelector] = None,
        error_threshold: int = 1,
    ) -> RolloutPolicy:
        """Start a staged canary rollout targeting an already-published `target_version`."""
        scope = scope or ScopeSelector("global", "default")
        with self._lock:
            target = (namespace, key, scope.scope_key)
            versions = self._versions.get(target, {})
            if target_version not in versions:
                raise VersionNotFoundError(f"Target version {target_version} not found for {target}")
            baseline_version = self._heads.get(target, 0)
            if baseline_version == 0:
                raise VersionNotFoundError(f"No active baseline version for {target}")

            policy = self._rollouts.create_rollout(
                rollout_id=rollout_id,
                namespace=namespace,
                key=key,
                scope=scope,
                baseline_version=baseline_version,
                target_version=target_version,
                stages=stages,
                error_threshold=error_threshold,
            )
            now_ms = time.monotonic_ns() // 1_000_000
            event = self._rev_log.append(
                namespace=namespace,
                key=key,
                scope=scope,
                version=target_version,
                op_type="ROLLOUT_STAGE",
                timestamp_ms=now_ms,
            )
        self._emit_cdc(event)
        return policy

    def advance_rollout(self, rollout_id: str) -> RolloutPolicy:
        with self._lock:
            policy = self._rollouts.advance_stage(rollout_id)
            target = (policy.namespace, policy.key, policy.scope.scope_key)
            if policy.status == RolloutStatus.COMPLETED:
                self._heads[target] = policy.target_version
            now_ms = time.monotonic_ns() // 1_000_000
            event = self._rev_log.append(
                namespace=policy.namespace,
                key=policy.key,
                scope=policy.scope,
                version=policy.target_version,
                op_type="ROLLOUT_STAGE",
                timestamp_ms=now_ms,
            )
        self._emit_cdc(event)
        return policy

    def report_rollout_health(
        self,
        rollout_id: str,
        instance_id: str,
        healthy: bool,
        reason: str = "",
    ) -> Optional[ConfigVersion]:
        """Record canary telemetry; auto-rollbacks if `reported_errors >= error_threshold`."""
        with self._lock:
            policy = self._rollouts.get_rollout(rollout_id)
            if healthy or policy.status != RolloutStatus.IN_PROGRESS:
                return None
            if instance_id not in policy.unhealthy_instances:
                policy.unhealthy_instances.add(instance_id)
                policy.reported_errors += 1
            if policy.reported_errors < policy.error_threshold:
                return None
            # Threshold breached -> automatic monotonic rollback to baseline!
            self._rollouts.mark_rolled_back(rollout_id)
            return self.rollback(
                namespace=policy.namespace,
                key=policy.key,
                target_version=policy.baseline_version,
                reason=f"Auto-rollback rollout {rollout_id}: {reason or 'error threshold breached'}",
                author="rollout-controller",
                scope=policy.scope,
            )

    def rollback(
        self,
        namespace: str,
        key: str,
        target_version: int,
        reason: str,
        author: str,
        scope: Optional[ScopeSelector] = None,
    ) -> ConfigVersion:
        """Create a NEW monotonic version copying `target_version`'s payload."""
        scope = scope or ScopeSelector("global", "default")
        with self._lock:
            target = (namespace, key, scope.scope_key)
            versions = self._versions.get(target)
            if not versions or target_version not in versions:
                raise VersionNotFoundError(
                    f"Cannot rollback {namespace}/{key} [{scope.scope_key}] to missing version {target_version}"
                )

            source_ver = versions[target_version]
            current_max = max(versions.keys())
            current_head = self._heads.get(target, current_max)
            new_version_num = current_max + 1
            now_ms = time.monotonic_ns() // 1_000_000

            # Cancel any active rollout on this target
            active_rollout = self._rollouts.get_active_rollout(namespace, key, scope)
            if active_rollout:
                self._rollouts.mark_rolled_back(active_rollout.rollout_id)

            event = self._rev_log.append(
                namespace=namespace,
                key=key,
                scope=scope,
                version=new_version_num,
                op_type="ROLLBACK",
                timestamp_ms=now_ms,
            )
            new_ver = ConfigVersion(
                namespace=namespace,
                key=key,
                scope=scope,
                version=new_version_num,
                global_revision=event.global_revision,
                payload=copy.deepcopy(source_ver.payload),
                etag=source_ver.etag,
                author=author,
                commit_message=f"Rollback to v{target_version}: {reason}",
                created_at_ms=now_ms,
                parent_version=current_head,
                rollback_of_version=target_version,
            )
            versions[new_version_num] = new_ver
            self._heads[target] = new_version_num
        self._emit_cdc(event)
        return new_ver

    def get_version_history(
        self,
        namespace: str,
        key: str,
        scope: Optional[ScopeSelector] = None,
    ) -> List[ConfigVersion]:
        scope = scope or ScopeSelector("global", "default")
        with self._lock:
            versions = self._versions.get((namespace, key, scope.scope_key), {})
            return [versions[v] for v in sorted(versions.keys())]

    def resolve_effective_config(
        self,
        namespace: str,
        key: str,
        client_ctx: ClientContext,
    ) -> Optional[ResolvedConfig]:
        """Merge all matching scopes in precedence order (`global < region < env < service < cluster < instance`)."""
        with self._lock:
            scopes = self._scopes_for_key.get((namespace, key))
            if not scopes:
                return None

            matched = [s for s in scopes if client_ctx.matches_scope(s)]
            if not matched:
                return None
            matched.sort(key=lambda s: s.precedence)

            merged: Dict[str, Any] = {}
            max_ver = 0
            max_rev = self._rev_log.current_revision
            any_applied = False

            for scope in matched:
                target = (namespace, key, scope.scope_key)
                head_ver = self._heads.get(target, 0)
                if head_ver == 0:
                    continue
                chosen_ver = self._rollouts.resolve_version_for_client(
                    namespace=namespace,
                    key=key,
                    scope=scope,
                    client_ctx=client_ctx,
                    head_version=head_ver,
                )
                ver_obj = self._versions[target].get(chosen_ver)
                if ver_obj is None:
                    continue
                merged = deep_merge(merged, ver_obj.payload)
                max_ver = max(max_ver, ver_obj.version)
                any_applied = True

            if not any_applied:
                return None

            return ResolvedConfig(
                namespace=namespace,
                key=key,
                payload=merged,
                etag=compute_etag(merged),
                effective_version=max_ver,
                global_revision=max_rev,
            )


# ---------------------------------------------------------------------------
# 6. Watch Fan-Out Broker (AP Data Plane Push / Long-Poll Stream)
# ---------------------------------------------------------------------------

class DeliveryMode(Enum):
    FULL_SNAPSHOT = "FULL_SNAPSHOT"
    JSON_MERGE_PATCH = "JSON_MERGE_PATCH"
    RESET_REQUIRED = "RESET_REQUIRED"


@dataclass(frozen=True)
class ConfigDelivery:
    namespace: str
    key: str
    effective_version: int
    global_revision: int
    etag: str
    delivery_mode: DeliveryMode
    payload: Dict[str, Any]


@dataclass
class WatchSubscription:
    namespace: str
    key: str
    last_seen_revision: int = 0
    known_etag: Optional[str] = None
    last_payload: Optional[Dict[str, Any]] = None


@dataclass
class WatchSession:
    client_id: str
    client_ctx: ClientContext
    subscriptions: Dict[Tuple[str, str], WatchSubscription] = field(default_factory=dict)
    pending_events: Deque[ConfigDelivery] = field(default_factory=deque)
    wake_event: threading.Event = field(default_factory=threading.Event)


class WatchBroker:
    """Regional Fan-Out Proxy delivering multiplexed deltas/snapshots without polling."""

    def __init__(self, store: VersionedConfigStore) -> None:
        self._store = store
        self._lock = threading.RLock()
        self._sessions: Dict[str, WatchSession] = {}
        self._online = True
        self._store.add_cdc_listener(self._on_revision_event)

    def set_online(self, online: bool) -> None:
        """Simulate data-plane proxy outage/recovery for resilience testing."""
        with self._lock:
            self._online = online

    def subscribe(
        self,
        client_ctx: ClientContext,
        targets: List[Tuple[str, str, int, Optional[str]]],  # (ns, key, last_seen_rev, known_etag)
    ) -> WatchSession:
        with self._lock:
            if not self._online:
                raise ConnectionError("WatchBroker unreachable")
            session = self._sessions.get(client_ctx.instance_id)
            if session is None:
                session = WatchSession(client_id=client_ctx.instance_id, client_ctx=client_ctx)
                self._sessions[client_ctx.instance_id] = session

            for ns, key, last_rev, known_etag in targets:
                sub = WatchSubscription(
                    namespace=ns,
                    key=key,
                    last_seen_revision=last_rev,
                    known_etag=known_etag,
                )
                session.subscriptions[(ns, key)] = sub
                self._catchup_subscription(session, sub)
            return session

    def _catchup_subscription(self, session: WatchSession, sub: WatchSubscription) -> None:
        """Replay missed revisions or issue `RESET_REQUIRED` if client fell behind compaction."""
        try:
            missed = self._store.revision_log.since(sub.last_seen_revision)
        except CompactedRevisionError:
            session.pending_events.append(
                ConfigDelivery(
                    namespace=sub.namespace,
                    key=sub.key,
                    effective_version=0,
                    global_revision=self._store.revision_log.current_revision,
                    etag="",
                    delivery_mode=DeliveryMode.RESET_REQUIRED,
                    payload={},
                )
            )
            session.wake_event.set()
            return

        relevant = [ev for ev in missed if ev.namespace == sub.namespace and ev.key == sub.key]
        if relevant or sub.last_seen_revision == 0:
            self._enqueue_effective_update(session, sub, self._store.revision_log.current_revision)

    def _on_revision_event(self, event: RevisionEvent) -> None:
        with self._lock:
            if not self._online:
                return
            for session in self._sessions.values():
                sub = session.subscriptions.get((event.namespace, event.key))
                if sub is None:
                    continue
                self._enqueue_effective_update(session, sub, event.global_revision)

    def _enqueue_effective_update(
        self,
        session: WatchSession,
        sub: WatchSubscription,
        global_revision: int,
    ) -> None:
        resolved = self._store.resolve_effective_config(sub.namespace, sub.key, session.client_ctx)
        if resolved is None:
            return
        sub.last_seen_revision = max(sub.last_seen_revision, global_revision)

        # ETag deduplication: skip pushing if client's effective resolved config didn't change!
        if sub.known_etag == resolved.etag:
            return

        # Decide between JSON Merge Patch delta vs Full Snapshot
        if sub.last_payload is not None:
            patch = compute_merge_patch(sub.last_payload, resolved.payload)
            if len(canonical_json(patch)) < len(canonical_json(resolved.payload)):
                delivery = ConfigDelivery(
                    namespace=sub.namespace,
                    key=sub.key,
                    effective_version=resolved.effective_version,
                    global_revision=global_revision,
                    etag=resolved.etag,
                    delivery_mode=DeliveryMode.JSON_MERGE_PATCH,
                    payload=patch,
                )
                sub.known_etag = resolved.etag
                sub.last_payload = copy.deepcopy(resolved.payload)
                session.pending_events.append(delivery)
                session.wake_event.set()
                return

        delivery = ConfigDelivery(
            namespace=sub.namespace,
            key=sub.key,
            effective_version=resolved.effective_version,
            global_revision=global_revision,
            etag=resolved.etag,
            delivery_mode=DeliveryMode.FULL_SNAPSHOT,
            payload=copy.deepcopy(resolved.payload),
        )
        sub.known_etag = resolved.etag
        sub.last_payload = copy.deepcopy(resolved.payload)
        session.pending_events.append(delivery)
        session.wake_event.set()

    def poll_events(self, client_id: str, timeout_s: float = 0.0) -> List[ConfigDelivery]:
        """Wait up to `timeout_s` for queued updates on the multiplexed stream."""
        with self._lock:
            if not self._online:
                raise ConnectionError("WatchBroker unreachable")
            session = self._sessions[client_id]
            if session.pending_events:
                items = list(session.pending_events)
                session.pending_events.clear()
                session.wake_event.clear()
                return items
            wake = session.wake_event

        if timeout_s > 0:
            wake.wait(timeout=timeout_s)

        with self._lock:
            if not self._online:
                raise ConnectionError("WatchBroker unreachable")
            items = list(session.pending_events)
            session.pending_events.clear()
            session.wake_event.clear()
            return items


# ---------------------------------------------------------------------------
# 7. Client SDK (RCU Snapshot Swap + Atomic LKG Disk Cache + Quarantine)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ClientSnapshot:
    namespace: str
    key: str
    version: int
    global_revision: int
    etag: str
    payload: Dict[str, Any]


class LKGFileStore:
    """Atomic Last-Known-Good (LKG) disk persistence and poison-pill quarantine tracker."""

    def __init__(self, base_dir: Path) -> None:
        self._base_dir = base_dir
        self._base_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _safe_name(namespace: str, key: str) -> str:
        raw = f"{namespace}__{key}".replace("/", "_")
        return raw

    def _lkg_path(self, namespace: str, key: str) -> Path:
        return self._base_dir / f"{self._safe_name(namespace, key)}.lkg.json"

    def _state_path(self, namespace: str, key: str) -> Path:
        return self._base_dir / f"{self._safe_name(namespace, key)}.state.json"

    @staticmethod
    def _atomic_write_json(path: Path, data: Dict[str, Any]) -> None:
        fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp_", suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    def save_lkg(self, snapshot: ClientSnapshot) -> None:
        data = {
            "namespace": snapshot.namespace,
            "key": snapshot.key,
            "version": snapshot.version,
            "global_revision": snapshot.global_revision,
            "etag": snapshot.etag,
            "payload": snapshot.payload,
        }
        self._atomic_write_json(self._lkg_path(snapshot.namespace, snapshot.key), data)

    def load_lkg(self, namespace: str, key: str) -> Optional[ClientSnapshot]:
        path = self._lkg_path(namespace, key)
        if not path.exists():
            return None
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return ClientSnapshot(
            namespace=data["namespace"],
            key=data["key"],
            version=data["version"],
            global_revision=data["global_revision"],
            etag=data["etag"],
            payload=data["payload"],
        )

    def _read_state(self, namespace: str, key: str) -> Dict[str, Any]:
        path = self._state_path(namespace, key)
        if not path.exists():
            return {"pending_version": None, "quarantined_versions": []}
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def _write_state(self, namespace: str, key: str, state: Dict[str, Any]) -> None:
        self._atomic_write_json(self._state_path(namespace, key), state)

    def mark_pending(self, namespace: str, key: str, version: int) -> None:
        state = self._read_state(namespace, key)
        state["pending_version"] = version
        self._write_state(namespace, key, state)

    def confirm_healthy(self, namespace: str, key: str, version: int) -> None:
        state = self._read_state(namespace, key)
        if state.get("pending_version") == version:
            state["pending_version"] = None
            self._write_state(namespace, key, state)

    def detect_and_quarantine_crash_loop(self, namespace: str, key: str) -> Set[int]:
        """If previous run died with an un-confirmed `pending_version`, quarantine it."""
        state = self._read_state(namespace, key)
        pending = state.get("pending_version")
        quarantined = set(state.get("quarantined_versions", []))
        if pending is not None:
            quarantined.add(int(pending))
            state["pending_version"] = None
            state["quarantined_versions"] = sorted(quarantined)
            self._write_state(namespace, key, state)
        return quarantined

    def get_quarantined(self, namespace: str, key: str) -> Set[int]:
        return set(self._read_state(namespace, key).get("quarantined_versions", []))


class ConfigClientSDK:
    """Application-facing SDK with RCU atomic reads, Watch sync, LKG fallback, and quarantine."""

    def __init__(
        self,
        client_ctx: ClientContext,
        store: VersionedConfigStore,
        broker: WatchBroker,
        lkg_dir: Path,
        local_validator: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        self._ctx = client_ctx
        self._store = store
        self._broker = broker
        self._lkg = LKGFileStore(lkg_dir)
        self._local_validator = local_validator
        # RCU pointer map: (namespace, key) -> immutable ClientSnapshot
        self._snapshots: Dict[Tuple[str, str], ClientSnapshot] = {}
        self._listeners: Dict[Tuple[str, str], List[Callable[[ClientSnapshot, ClientSnapshot], None]]] = {}
        self._quarantined: Dict[Tuple[str, str], Set[int]] = {}
        self._apply_lock = threading.Lock()

    def register_listener(
        self,
        namespace: str,
        key: str,
        callback: Callable[[ClientSnapshot, ClientSnapshot], None],
    ) -> None:
        self._listeners.setdefault((namespace, key), []).append(callback)

    def get_snapshot(self, namespace: str, key: str) -> Optional[ClientSnapshot]:
        """Lock-free RCU read of current immutable config snapshot."""
        return self._snapshots.get((namespace, key))

    def get_value(self, namespace: str, key: str, field_name: str, default: Any = None) -> Any:
        snap = self._snapshots.get((namespace, key))
        if snap is None:
            return default
        return snap.payload.get(field_name, default)

    def bootstrap(self, targets: List[Tuple[str, str]]) -> None:
        """Startup path: detect crash loops, pull from broker/store, fallback to LKG if offline."""
        for ns, key in targets:
            quarantined = self._lkg.detect_and_quarantine_crash_loop(ns, key)
            self._quarantined[(ns, key)] = quarantined
            lkg_snap = self._lkg.load_lkg(ns, key)
            if lkg_snap is not None:
                self._snapshots[(ns, key)] = lkg_snap

        # Attempt remote Watch subscription & catch-up; survive outage via LKG!
        sub_targets = []
        for ns, key in targets:
            snap = self._snapshots.get((ns, key))
            sub_targets.append((ns, key, snap.global_revision if snap else 0, snap.etag if snap else None))

        try:
            self._broker.subscribe(self._ctx, sub_targets)
            self.sync_once(timeout_s=0.0)
        except ConnectionError:
            # AP Data Plane behavior: boot cleanly on LKG when remote is unreachable
            if any((ns, key) not in self._snapshots for ns, key in targets):
                raise

    def sync_once(self, timeout_s: float = 0.0) -> int:
        """Process queued Watch events with validation, RCU swap, and two-phase LKG commit."""
        events = self._broker.poll_events(self._ctx.instance_id, timeout_s=timeout_s)
        applied_count = 0
        for ev in events:
            if ev.delivery_mode == DeliveryMode.RESET_REQUIRED:
                # Client fell behind revision log compaction -> fetch full snapshot & re-subscribe
                resolved = self._store.resolve_effective_config(ev.namespace, ev.key, self._ctx)
                if resolved is None:
                    continue
                ev = ConfigDelivery(
                    namespace=ev.namespace,
                    key=ev.key,
                    effective_version=resolved.effective_version,
                    global_revision=resolved.global_revision,
                    etag=resolved.etag,
                    delivery_mode=DeliveryMode.FULL_SNAPSHOT,
                    payload=resolved.payload,
                )
                self._broker.subscribe(
                    self._ctx,
                    [(ev.namespace, ev.key, resolved.global_revision, resolved.etag)],
                )

            if self._apply_delivery(ev):
                applied_count += 1
        return applied_count

    def _apply_delivery(self, ev: ConfigDelivery) -> bool:
        target = (ev.namespace, ev.key)
        quarantined = self._quarantined.setdefault(target, self._lkg.get_quarantined(*target))
        if ev.effective_version in quarantined:
            return False

        with self._apply_lock:
            old_snap = self._snapshots.get(target)
            if ev.delivery_mode == DeliveryMode.JSON_MERGE_PATCH:
                if old_snap is None:
                    resolved = self._store.resolve_effective_config(ev.namespace, ev.key, self._ctx)
                    if resolved is None:
                        return False
                    new_payload = resolved.payload
                else:
                    new_payload = deep_merge(old_snap.payload, ev.payload)
            else:
                new_payload = copy.deepcopy(ev.payload)

            if self._local_validator is not None:
                self._local_validator(new_payload)

            new_snap = ClientSnapshot(
                namespace=ev.namespace,
                key=ev.key,
                version=ev.effective_version,
                global_revision=ev.global_revision,
                etag=ev.etag,
                payload=new_payload,
            )

            # Two-phase LKG: mark pending BEFORE firing app listeners
            self._lkg.mark_pending(ev.namespace, ev.key, new_snap.version)
            # Atomic RCU pointer swap
            self._snapshots[target] = new_snap

            if old_snap is not None:
                for cb in self._listeners.get(target, []):
                    cb(old_snap, new_snap)

            # Confirm healthy -> clear pending & atomically persist LKG
            self._lkg.confirm_healthy(ev.namespace, ev.key, new_snap.version)
            self._lkg.save_lkg(new_snap)
            return True


# ---------------------------------------------------------------------------
# 8. Comprehensive Test Suite
# ---------------------------------------------------------------------------

def run_tests() -> None:
    # ------------------------------------------------------------------
    # Test 1: 3-Layer Validation (Schema + Semantic Policy) + CAS + Idempotency
    # ------------------------------------------------------------------
    schema_val = SchemaValidator()
    schema_val.register_schema(
        "payments",
        "checkout.json",
        {
            "timeout_ms": FieldRule(int, required=True, min_val=10, max_val=30_000),
            "retry_count": FieldRule(int, required=True, min_val=0, max_val=5),
            "feature_x": FieldRule(bool, required=False),
        },
    )
    policy_val = PolicyValidator()
    policy_val.register_policy(
        "payments",
        "checkout.json",
        lambda p: (
            "retry_count * timeout_ms must not exceed 60000ms"
            if p["retry_count"] * p["timeout_ms"] > 60_000
            else None
        ),
    )
    store = VersionedConfigStore(CompositeValidator([schema_val, policy_val]), max_retained_revisions=5)

    # Schema rejection
    try:
        store.publish("payments", "checkout.json", {"timeout_ms": 5, "retry_count": 1}, "alice", "bad min")
        raise AssertionError("Expected ConfigValidationError for timeout_ms < 10")
    except ConfigValidationError:
        pass

    # Semantic policy rejection (passes schema, fails cross-field invariant)
    try:
        store.publish("payments", "checkout.json", {"timeout_ms": 20_000, "retry_count": 4}, "alice", "too long")
        raise AssertionError("Expected ConfigValidationError for retry_count * timeout_ms > 60000")
    except ConfigValidationError:
        pass

    # Valid v1 + Idempotency
    v1 = store.publish(
        "payments",
        "checkout.json",
        {"timeout_ms": 1000, "retry_count": 2, "feature_x": False},
        author="alice",
        commit_message="initial",
        idempotency_key="req-001",
    )
    v1_dup = store.publish(
        "payments",
        "checkout.json",
        {"timeout_ms": 1000, "retry_count": 2, "feature_x": False},
        author="alice",
        commit_message="initial",
        idempotency_key="req-001",
    )
    assert v1.version == 1 and v1_dup.version == 1

    # CAS mismatch check
    try:
        store.publish(
            "payments",
            "checkout.json",
            {"timeout_ms": 1500, "retry_count": 2},
            author="bob",
            commit_message="stale edit",
            expected_base_version=0,
        )
        raise AssertionError("Expected ConcurrentModificationError")
    except ConcurrentModificationError:
        pass

    # ------------------------------------------------------------------
    # Test 2: Hierarchical Scope Resolution & ETag Deduplication
    # ------------------------------------------------------------------
    broker = WatchBroker(store)
    us_ctx = ClientContext(instance_id="pod-us-1", region="us-east", env="prod", service="checkout")
    eu_ctx = ClientContext(instance_id="pod-eu-1", region="eu-west", env="prod", service="checkout")

    store.publish(
        "payments",
        "checkout.json",
        {"timeout_ms": 2000, "retry_count": 3},
        author="alice",
        commit_message="eu override",
        scope=ScopeSelector("region", "eu-west"),
    )

    with tempfile.TemporaryDirectory() as tmpdir:
        us_sdk = ConfigClientSDK(us_ctx, store, broker, Path(tmpdir) / "us")
        eu_sdk = ConfigClientSDK(eu_ctx, store, broker, Path(tmpdir) / "eu")

        us_sdk.bootstrap([("payments", "checkout.json")])
        eu_sdk.bootstrap([("payments", "checkout.json")])

        assert us_sdk.get_value("payments", "checkout.json", "timeout_ms") == 1000
        assert eu_sdk.get_value("payments", "checkout.json", "timeout_ms") == 2000

        # Editing eu-west again should NOT trigger a redundant event for us-east!
        store.publish(
            "payments",
            "checkout.json",
            {"timeout_ms": 2500, "retry_count": 3},
            author="alice",
            commit_message="eu override 2",
            scope=ScopeSelector("region", "eu-west"),
            expected_base_version=1,
        )
        assert us_sdk.sync_once() == 0, "ETag dedup should skip unaffected region"
        assert eu_sdk.sync_once() == 1
        assert eu_sdk.get_value("payments", "checkout.json", "timeout_ms") == 2500

    # ------------------------------------------------------------------
    # Test 3: Monotonic Rollback + Delta Merge Patch Delivery
    # ------------------------------------------------------------------
    with tempfile.TemporaryDirectory() as tmpdir:
        sdk = ConfigClientSDK(us_ctx, store, broker, Path(tmpdir) / "rollback")
        sdk.bootstrap([("payments", "checkout.json")])
        assert sdk.get_snapshot("payments", "checkout.json").version == 1

        v2 = store.publish(
            "payments",
            "checkout.json",
            {"timeout_ms": 5000, "retry_count": 2, "feature_x": True},
            author="bob",
            commit_message="enable feature_x",
            expected_base_version=1,
        )
        assert v2.version == 2
        assert sdk.sync_once() == 1
        assert sdk.get_value("payments", "checkout.json", "feature_x") is True
        assert sdk.get_snapshot("payments", "checkout.json").version == 2

        # Rollback to v1 MUST create v3 (monotonic!), NOT revert version number to 1
        v3 = store.rollback("payments", "checkout.json", target_version=1, reason="latency spike", author="oncall")
        assert v3.version == 3 and v3.rollback_of_version == 1
        assert sdk.sync_once() == 1
        snap_after = sdk.get_snapshot("payments", "checkout.json")
        assert snap_after is not None
        assert snap_after.version == 3
        assert snap_after.payload["feature_x"] is False
        assert snap_after.payload["timeout_ms"] == 1000

    # ------------------------------------------------------------------
    # Test 4: Deterministic Canary Rollout + Automated Health Rollback
    # ------------------------------------------------------------------
    canary_store = VersionedConfigStore()
    canary_broker = WatchBroker(canary_store)
    canary_store.publish("search", "ranking.json", {"algo": "bm25", "weight": 1.0}, "ml", "baseline v1")
    v2_cand = canary_store.publish(
        "search",
        "ranking.json",
        {"algo": "neural-v2", "weight": 1.5},
        "ml",
        "candidate v2",
        expected_base_version=1,
        activate_immediately=False,
    )
    policy = canary_store.start_rollout(
        rollout_id="ro-search-1",
        namespace="search",
        key="ranking.json",
        target_version=v2_cand.version,
        stages=[
            RolloutStage(percentage=20, required_labels={"canary": "true"}),
            RolloutStage(percentage=100),
        ],
        error_threshold=1,
    )

    canary_ctx = ClientContext(instance_id="search-canary-1", labels={"canary": "true"})
    canary_resolved = canary_store.resolve_effective_config("search", "ranking.json", canary_ctx)
    assert canary_resolved is not None and canary_resolved.payload["algo"] == "neural-v2"

    # Find an instance outside the 20% bucket to verify baseline isolation
    prod_ctx = None
    for idx in range(100):
        candidate_id = f"search-prod-{idx}"
        if RolloutController.canary_bucket("search", "ranking.json", policy.rollout_id, candidate_id) >= 20:
            prod_ctx = ClientContext(instance_id=candidate_id)
            break
    assert prod_ctx is not None
    prod_resolved = canary_store.resolve_effective_config("search", "ranking.json", prod_ctx)
    assert prod_resolved is not None and prod_resolved.payload["algo"] == "bm25"

    # Canary reports error -> automatic monotonic rollback creates v3 copying v1!
    rb_ver = canary_store.report_rollout_health(
        policy.rollout_id,
        canary_ctx.instance_id,
        healthy=False,
        reason="p99 latency regression",
    )
    assert rb_ver is not None and rb_ver.version == 3 and rb_ver.rollback_of_version == 1
    assert policy.status == RolloutStatus.ROLLED_BACK
    assert canary_store.resolve_effective_config("search", "ranking.json", canary_ctx).payload["algo"] == "bm25"

    # ------------------------------------------------------------------
    # Test 5: Control-Plane / Broker Outage Survival (LKG Disk Cache)
    # ------------------------------------------------------------------
    with tempfile.TemporaryDirectory() as tmpdir:
        lkg_path = Path(tmpdir) / "lkg"
        ctx = ClientContext(instance_id="orders-1", env="prod", service="orders")
        canary_store.publish("orders", "limits.json", {"max_rps": 500}, "sre", "v1")

        sdk1 = ConfigClientSDK(ctx, canary_store, canary_broker, lkg_path)
        sdk1.bootstrap([("orders", "limits.json")])
        assert sdk1.get_value("orders", "limits.json", "max_rps") == 500

        # Broker goes completely offline; process restarts as sdk2 -> boots from LKG!
        canary_broker.set_online(False)
        sdk2 = ConfigClientSDK(ctx, canary_store, canary_broker, lkg_path)
        sdk2.bootstrap([("orders", "limits.json")])
        assert sdk2.get_value("orders", "limits.json", "max_rps") == 500
        canary_broker.set_online(True)

    # ------------------------------------------------------------------
    # Test 6: Poison-Pill Crash-Loop Quarantine
    # ------------------------------------------------------------------
    with tempfile.TemporaryDirectory() as tmpdir:
        lkg_path = Path(tmpdir) / "poison"
        ctx = ClientContext(instance_id="worker-poison-1")
        canary_store.publish("worker", "flags.json", {"mode": "safe"}, "sre", "v1")
        sdk_a = ConfigClientSDK(ctx, canary_store, canary_broker, lkg_path)
        sdk_a.bootstrap([("worker", "flags.json")])

        # Publish v2 (poison pill that causes listener to crash the process)
        canary_store.publish("worker", "flags.json", {"mode": "crash"}, "sre", "v2", expected_base_version=1)

        def _crashing_listener(old_s: ClientSnapshot, new_s: ClientSnapshot) -> None:
            if new_s.payload.get("mode") == "crash":
                raise RuntimeError("Simulated process crash inside on_change!")

        sdk_a.register_listener("worker", "flags.json", _crashing_listener)
        try:
            sdk_a.sync_once()
            raise AssertionError("Expected simulated crash")
        except RuntimeError:
            pass

        # Process restarts cleanly -> detects un-cleared pending_version=2 -> quarantines v2 & boots LKG v1!
        sdk_b = ConfigClientSDK(ctx, canary_store, canary_broker, lkg_path)
        sdk_b.bootstrap([("worker", "flags.json")])
        assert sdk_b.get_value("worker", "flags.json", "mode") == "safe"
        assert 2 in LKGFileStore(lkg_path).get_quarantined("worker", "flags.json")

    # ------------------------------------------------------------------
    # Test 7: Revision Log Compaction Catch-up (`RESET_REQUIRED`)
    # ------------------------------------------------------------------
    compact_store = VersionedConfigStore(max_retained_revisions=3)
    compact_broker = WatchBroker(compact_store)
    compact_store.publish("edge", "routes.json", {"v": 1}, "ops", "v1")
    with tempfile.TemporaryDirectory() as tmpdir:
        ctx = ClientContext(instance_id="edge-node-1")
        edge_sdk = ConfigClientSDK(ctx, compact_store, compact_broker, Path(tmpdir))
        edge_sdk.bootstrap([("edge", "routes.json")])
        assert edge_sdk.get_value("edge", "routes.json", "v") == 1

        # Disconnect simulation: advance 5 revisions past max_retained=3
        compact_broker.set_online(False)
        for ver in range(2, 7):
            compact_store.publish("edge", "routes.json", {"v": ver}, "ops", f"v{ver}", expected_base_version=ver - 1)
        compact_broker.set_online(True)

        # Reconnect with stale revision=1 -> broker emits RESET_REQUIRED -> SDK performs full snapshot resync!
        edge_sdk.bootstrap([("edge", "routes.json")])
        assert edge_sdk.get_value("edge", "routes.json", "v") == 6

    print(
        "All Distributed Configuration System LLD tests passed "
        "(3-Layer Validation, CAS & Idempotency, Hierarchical Scopes & ETag Dedup, "
        "Monotonic Rollback & Delta Patches, Canary Bucketing & Auto-Rollback, "
        "Outage LKG Survival, Poison-Pill Quarantine, and Compaction Resync)."
    )


if __name__ == "__main__":
    run_tests()
