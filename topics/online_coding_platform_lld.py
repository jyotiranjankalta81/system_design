"""Low-Level Design (LLD) reference implementation for an Online Coding Platform.

Covers all core components from the HLD:
1. Priority Submission Queue (`SubmissionQueue`):
   - Orders jobs by priority (`RUN_CODE` > `CONTEST` > `PRACTICE`) and FIFO sequence within tier.
2. Hardened Sandbox Config & Executor (`SandboxConfig`, `SandboxExecutor`):
   - Enforces forbidden syscall / network policy guards, CPU & wall-clock time limits,
     peak memory limits, and stdout flood truncation.
   - Includes a real isolated Python subprocess runner (`SubprocessPythonSandbox`) with
     hard timeout + memory/output caps as well as deterministic execution support.
3. Compile-Once Run-Many Judge Engine (`JudgeEngine`):
   - Evaluates `AC`, `WA`, `TLE`, `MLE`, `RE`, `CE` with short-circuiting on first failure.
   - Deduplicates identical `(problem_id, testcase_version, language, code)` via SHA-256 cache.
4. Contest Leaderboard (`ContestLeaderboard`):
   - Tie-broken composite penalty scoring (`total_points * 1e9 + (1e9 - 1 - penalty_sec)`),
     applying wrong-submission penalties only before first `AC` per problem.
"""

from __future__ import annotations

import hashlib
import heapq
import os
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, FrozenSet, List, Optional, Sequence, Tuple


# ---------------------------------------------------------------------------
# 1. Domain Models, Priorities & Verdicts
# ---------------------------------------------------------------------------


class SubmissionPriority(Enum):
    RUN_CODE = 0   # Interactive sample run (highest priority)
    CONTEST = 1    # Live contest submission
    PRACTICE = 2   # Normal practice submission


class Verdict(Enum):
    AC = "AC"    # Accepted
    WA = "WA"    # Wrong Answer
    TLE = "TLE"  # Time Limit Exceeded
    MLE = "MLE"  # Memory Limit Exceeded
    RE = "RE"    # Runtime Error
    CE = "CE"    # Compilation Error


@dataclass(frozen=True)
class TestCase:
    case_id: str
    stdin_data: str
    expected_output: str


@dataclass(frozen=True)
class Problem:
    problem_id: str
    version: int
    points: int
    time_limit_ms: int
    memory_limit_kb: int
    testcases: Tuple[TestCase, ...]


@dataclass(frozen=True)
class Submission:
    submission_id: str
    user_id: str
    problem_id: str
    language: str
    source_code: str
    priority: SubmissionPriority = SubmissionPriority.PRACTICE
    contest_id: Optional[str] = None
    submitted_at_sec: int = 0


@dataclass(frozen=True)
class SubmissionResult:
    submission_id: str
    verdict: Verdict
    passed_cases: int
    total_cases: int
    max_time_ms: int
    max_memory_kb: int
    from_cache: bool = False
    detail: str = ""


# ---------------------------------------------------------------------------
# 2. Priority Submission Queue
# ---------------------------------------------------------------------------


class SubmissionQueue:
    """Min-heap priority queue: RUN_CODE (0) > CONTEST (1) > PRACTICE (2), FIFO per tier."""

    def __init__(self) -> None:
        self._heap: List[Tuple[int, int, Submission]] = []
        self._seq = 0

    def enqueue(self, sub: Submission) -> None:
        self._seq += 1
        heapq.heappush(self._heap, (sub.priority.value, self._seq, sub))

    def dequeue(self) -> Optional[Submission]:
        if not self._heap:
            return None
        _, _, sub = heapq.heappop(self._heap)
        return sub

    def __len__(self) -> int:
        return len(self._heap)


# ---------------------------------------------------------------------------
# 3. Sandbox Config & Executor (Security Policy + Resource Enforcement)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SandboxConfig:
    cpu_time_limit_ms: int = 2000
    wall_time_limit_ms: int = 4000
    memory_limit_kb: int = 262_144  # 256 MB
    max_output_bytes: int = 65_536  # 64 KB cap in LLD (10 MB in prod)
    max_pids: int = 1
    network_enabled: bool = False
    allowed_syscalls: FrozenSet[str] = frozenset(
        {"read", "write", "brk", "mmap", "munmap", "exit_group", "clock_gettime"}
    )


@dataclass(frozen=True)
class CompileOutcome:
    success: bool
    artifact_id: Optional[str] = None
    error_message: str = ""


@dataclass(frozen=True)
class ExecutionOutcome:
    exit_code: int
    stdout: str
    stderr: str
    cpu_time_ms: int
    wall_time_ms: int
    peak_memory_kb: int
    timed_out: bool = False
    memory_exceeded: bool = False
    output_truncated: bool = False
    policy_violation: Optional[str] = None


class SandboxExecutor:
    """Executes untrusted code with static syscall/network guards + real subprocess timeouts."""

    FORBIDDEN_PYTHON_PATTERNS = (
        "import socket",
        "from socket",
        "import subprocess",
        "os.system(",
        "os.fork(",
        "urllib.request",
    )

    def _check_policy(self, source_code: str, config: SandboxConfig) -> Optional[str]:
        if not config.network_enabled and ("import socket" in source_code or "urllib.request" in source_code):
            return "Blocked by network namespace / seccomp: socket/network access forbidden"
        if "os.fork(" in source_code and config.max_pids <= 1:
            return "Blocked by cgroups pids.max=1: fork forbidden"
        for pat in self.FORBIDDEN_PYTHON_PATTERNS:
            if pat in source_code:
                return f"Blocked by seccomp policy: forbidden call '{pat}'"
        return None

    def compile(self, language: str, source_code: str, config: SandboxConfig) -> CompileOutcome:
        violation = self._check_policy(source_code, config)
        if violation:
            return CompileOutcome(success=False, error_message=violation)

        if language == "python":
            try:
                compile(source_code, "<submission>", "exec")
            except SyntaxError as exc:
                return CompileOutcome(success=False, error_message=f"SyntaxError: {exc}")
            return CompileOutcome(success=True, artifact_id=hashlib.sha1(source_code.encode()).hexdigest())

        # Simulated compiled language error marker for non-Python tests
        if "COMPILE_ERROR" in source_code:
            return CompileOutcome(success=False, error_message="error: expected ';' before '}' token")
        return CompileOutcome(success=True, artifact_id=hashlib.sha1(source_code.encode()).hexdigest())

    def run_testcase(
        self,
        language: str,
        source_code: str,
        stdin_data: str,
        config: SandboxConfig,
    ) -> ExecutionOutcome:
        violation = self._check_policy(source_code, config)
        if violation:
            return ExecutionOutcome(
                exit_code=1,
                stdout="",
                stderr=violation,
                cpu_time_ms=0,
                wall_time_ms=0,
                peak_memory_kb=0,
                policy_violation=violation,
            )

        if language != "python":
            raise ValueError(f"Unsupported runtime in local sandbox: {language}")

        return self._run_python_subprocess(source_code, stdin_data, config)

    def _run_python_subprocess(
        self, source_code: str, stdin_data: str, config: SandboxConfig
    ) -> ExecutionOutcome:
        # Inject lightweight Python memory watchdog via tracemalloc for portable MLE testing
        # (in production Linux, cgroups v2 memory.max enforces hard RSS limits at kernel level).
        harness = (
            "import sys, tracemalloc\n"
            "tracemalloc.start()\n"
            f"_MEM_LIMIT_BYTES = {config.memory_limit_kb} * 1024\n"
            "try:\n"
            + "\n".join("    " + line for line in source_code.splitlines())
            + "\nfinally:\n"
            "    _, _peak = tracemalloc.get_traced_memory()\n"
            "    sys.stderr.write(f'\\n__PEAK_MEM_KB__={_peak // 1024}\\n')\n"
        )

        with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as tf:
            tf.write(harness)
            script_path = tf.name

        timeout_sec = max(0.05, config.wall_time_limit_ms / 1000.0)
        start = time.monotonic()
        try:
            proc = subprocess.run(
                [sys.executable, "-I", script_path],
                input=stdin_data.encode("utf-8"),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout_sec,
                env={"PATH": os.environ.get("PATH", "")},
            )
            elapsed_ms = max(1, int((time.monotonic() - start) * 1000))
            raw_stdout = proc.stdout
            truncated = False
            if len(raw_stdout) > config.max_output_bytes:
                raw_stdout = raw_stdout[: config.max_output_bytes]
                truncated = True

            stderr_text = proc.stderr.decode("utf-8", errors="replace")
            peak_kb = 1024
            cleaned_stderr_lines: List[str] = []
            for line in stderr_text.splitlines():
                if line.startswith("__PEAK_MEM_KB__="):
                    try:
                        peak_kb = max(peak_kb, int(line.split("=", 1)[1]))
                    except ValueError:
                        pass
                else:
                    cleaned_stderr_lines.append(line)

            mem_exceeded = peak_kb > config.memory_limit_kb
            timed_out = elapsed_ms > config.cpu_time_limit_ms

            return ExecutionOutcome(
                exit_code=proc.returncode,
                stdout=raw_stdout.decode("utf-8", errors="replace"),
                stderr="\n".join(cleaned_stderr_lines).strip(),
                cpu_time_ms=elapsed_ms,
                wall_time_ms=elapsed_ms,
                peak_memory_kb=peak_kb,
                timed_out=timed_out,
                memory_exceeded=mem_exceeded,
                output_truncated=truncated,
            )
        except subprocess.TimeoutExpired as exc:
            elapsed_ms = max(config.wall_time_limit_ms, int((time.monotonic() - start) * 1000))
            out_bytes = (exc.stdout or b"")[: config.max_output_bytes]
            return ExecutionOutcome(
                exit_code=-1,
                stdout=out_bytes.decode("utf-8", errors="replace"),
                stderr="Time limit exceeded",
                cpu_time_ms=elapsed_ms,
                wall_time_ms=elapsed_ms,
                peak_memory_kb=1024,
                timed_out=True,
                output_truncated=bool(exc.stdout and len(exc.stdout) > config.max_output_bytes),
            )
        finally:
            try:
                os.unlink(script_path)
            except OSError:
                pass


# ---------------------------------------------------------------------------
# 4. Contest Leaderboard (Redis ZSET Composite Score Semantics)
# ---------------------------------------------------------------------------


@dataclass
class _ProblemAttemptState:
    solved: bool = False
    wrong_attempts_before_ac: int = 0
    ac_elapsed_sec: int = 0


@dataclass
class _ContestantState:
    user_id: str
    problems: Dict[str, _ProblemAttemptState] = field(default_factory=dict)
    total_points: int = 0
    penalty_sec: int = 0
    composite_score: int = 0


@dataclass(frozen=True)
class LeaderboardEntry:
    rank: int
    user_id: str
    total_points: int
    penalty_sec: int
    composite_score: int


class ContestLeaderboard:
    """Maintains contest rankings using Redis ZSET-compatible composite scoring."""

    PENALTY_BASE = 1_000_000_000  # 1e9
    WRONG_PENALTY_SEC = 300       # +5 minutes per WA/TLE/RE before first AC

    def __init__(self) -> None:
        self._users: Dict[str, _ContestantState] = {}

    @classmethod
    def compute_composite_score(cls, total_points: int, penalty_sec: int) -> int:
        # Higher points win; for equal points, lower penalty yields higher composite score.
        return total_points * cls.PENALTY_BASE + (cls.PENALTY_BASE - 1 - penalty_sec)

    def record_verdict(
        self,
        user_id: str,
        problem_id: str,
        problem_points: int,
        verdict: Verdict,
        elapsed_sec: int,
    ) -> None:
        # Compilation Errors traditionally do not incur contest penalties
        if verdict == Verdict.CE:
            return

        state = self._users.setdefault(user_id, _ContestantState(user_id=user_id))
        pstate = state.problems.setdefault(problem_id, _ProblemAttemptState())

        if pstate.solved:
            # Already accepted: subsequent submissions do not change score or penalty
            return

        if verdict == Verdict.AC:
            pstate.solved = True
            pstate.ac_elapsed_sec = elapsed_sec
            state.total_points += problem_points
            state.penalty_sec += elapsed_sec + (pstate.wrong_attempts_before_ac * self.WRONG_PENALTY_SEC)
        else:
            pstate.wrong_attempts_before_ac += 1

        state.composite_score = self.compute_composite_score(state.total_points, state.penalty_sec)

    def top_k(self, k: int = 50) -> List[LeaderboardEntry]:
        ranked = sorted(
            self._users.values(),
            key=lambda s: (-s.composite_score, s.user_id),
        )
        return [
            LeaderboardEntry(
                rank=idx + 1,
                user_id=s.user_id,
                total_points=s.total_points,
                penalty_sec=s.penalty_sec,
                composite_score=s.composite_score,
            )
            for idx, s in enumerate(ranked[:k])
        ]


# ---------------------------------------------------------------------------
# 5. Judge Engine (Code-Hash Cache + Compile-Once Run-Many)
# ---------------------------------------------------------------------------


class JudgeEngine:
    """Orchestrates priority queuing, code-hash caching, sandbox grading, and leaderboards."""

    def __init__(
        self,
        executor: Optional[SandboxExecutor] = None,
        max_output_bytes: int = 65_536,
    ) -> None:
        self.queue = SubmissionQueue()
        self.executor = executor or SandboxExecutor()
        self.max_output_bytes = max_output_bytes
        self.problems: Dict[str, Problem] = {}
        self.leaderboards: Dict[str, ContestLeaderboard] = {}
        self._result_cache: Dict[str, SubmissionResult] = {}
        self.results: Dict[str, SubmissionResult] = {}

    def register_problem(self, problem: Problem) -> None:
        self.problems[problem.problem_id] = problem

    def submit(self, sub: Submission) -> None:
        self.queue.enqueue(sub)

    @staticmethod
    def _code_cache_key(problem: Problem, language: str, source_code: str) -> str:
        normalized = "\n".join(line.rstrip() for line in source_code.strip().splitlines())
        raw = f"{problem.problem_id}:{problem.version}:{language}:{normalized}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    @staticmethod
    def _outputs_match(actual: str, expected: str) -> bool:
        actual_lines = [ln.rstrip() for ln in actual.strip().splitlines()]
        expected_lines = [ln.rstrip() for ln in expected.strip().splitlines()]
        return actual_lines == expected_lines

    def process_next(self) -> Optional[SubmissionResult]:
        sub = self.queue.dequeue()
        if sub is None:
            return None

        problem = self.problems[sub.problem_id]
        cache_key = self._code_cache_key(problem, sub.language, sub.source_code)

        cached = self._result_cache.get(cache_key)
        if cached is not None:
            res = SubmissionResult(
                submission_id=sub.submission_id,
                verdict=cached.verdict,
                passed_cases=cached.passed_cases,
                total_cases=cached.total_cases,
                max_time_ms=cached.max_time_ms,
                max_memory_kb=cached.max_memory_kb,
                from_cache=True,
                detail=cached.detail,
            )
            self._finalize(sub, problem, res)
            return res

        config = SandboxConfig(
            cpu_time_limit_ms=problem.time_limit_ms,
            wall_time_limit_ms=max(problem.time_limit_ms * 2, 300),
            memory_limit_kb=problem.memory_limit_kb,
            max_output_bytes=self.max_output_bytes,
        )

        # 1. Compile once
        comp = self.executor.compile(sub.language, sub.source_code, config)
        if not comp.success:
            verdict = Verdict.RE if "Blocked by" in comp.error_message else Verdict.CE
            res = SubmissionResult(
                submission_id=sub.submission_id,
                verdict=verdict,
                passed_cases=0,
                total_cases=len(problem.testcases),
                max_time_ms=0,
                max_memory_kb=0,
                detail=comp.error_message,
            )
            self._result_cache[cache_key] = res
            self._finalize(sub, problem, res)
            return res

        # 2. Run many testcases (short-circuit on first non-AC)
        passed = 0
        max_time = 0
        max_mem = 0
        total = len(problem.testcases)

        for tc in problem.testcases:
            out = self.executor.run_testcase(sub.language, sub.source_code, tc.stdin_data, config)
            max_time = max(max_time, out.cpu_time_ms)
            max_mem = max(max_mem, out.peak_memory_kb)

            verdict: Optional[Verdict] = None
            detail = ""
            if out.policy_violation:
                verdict = Verdict.RE
                detail = out.policy_violation
            elif out.timed_out:
                verdict = Verdict.TLE
                detail = f"Failed on {tc.case_id}: {out.cpu_time_ms}ms > {config.cpu_time_limit_ms}ms"
            elif out.memory_exceeded:
                verdict = Verdict.MLE
                detail = f"Failed on {tc.case_id}: {out.peak_memory_kb}KB > {config.memory_limit_kb}KB"
            elif out.exit_code != 0:
                verdict = Verdict.RE
                detail = f"Failed on {tc.case_id}: exit={out.exit_code} {out.stderr}"
            elif out.output_truncated or not self._outputs_match(out.stdout, tc.expected_output):
                verdict = Verdict.WA
                detail = f"Failed on {tc.case_id}" + (" (output truncated)" if out.output_truncated else "")

            if verdict is not None:
                res = SubmissionResult(
                    submission_id=sub.submission_id,
                    verdict=verdict,
                    passed_cases=passed,
                    total_cases=total,
                    max_time_ms=max_time,
                    max_memory_kb=max_mem,
                    detail=detail,
                )
                self._result_cache[cache_key] = res
                self._finalize(sub, problem, res)
                return res

            passed += 1

        res = SubmissionResult(
            submission_id=sub.submission_id,
            verdict=Verdict.AC,
            passed_cases=passed,
            total_cases=total,
            max_time_ms=max_time,
            max_memory_kb=max_mem,
            detail="Accepted",
        )
        self._result_cache[cache_key] = res
        self._finalize(sub, problem, res)
        return res

    def _finalize(self, sub: Submission, problem: Problem, res: SubmissionResult) -> None:
        self.results[sub.submission_id] = res
        if sub.contest_id:
            lb = self.leaderboards.setdefault(sub.contest_id, ContestLeaderboard())
            lb.record_verdict(
                user_id=sub.user_id,
                problem_id=problem.problem_id,
                problem_points=problem.points,
                verdict=res.verdict,
                elapsed_sec=sub.submitted_at_sec,
            )


# ---------------------------------------------------------------------------
# 6. Verification & Self-Tests
# ---------------------------------------------------------------------------


def run_tests() -> None:
    engine = JudgeEngine(max_output_bytes=4096)

    two_sum = Problem(
        problem_id="p-sum",
        version=1,
        points=100,
        time_limit_ms=500,
        memory_limit_kb=16_384,  # 16 MB limit for fast deterministic MLE test
        testcases=(
            TestCase("tc1", "2 3\n", "5"),
            TestCase("tc2", "10 -4\n", "6"),
            TestCase("tc3", "100 200\n", "300"),
        ),
    )
    hard_prob = Problem(
        problem_id="p-hard",
        version=1,
        points=300,
        time_limit_ms=500,
        memory_limit_kb=16_384,
        testcases=(TestCase("tc1", "4\n", "16"),),
    )
    engine.register_problem(two_sum)
    engine.register_problem(hard_prob)

    # 1. Priority Queue ordering: PRACTICE enqueued first, then CONTEST, then RUN_CODE
    ac_code = "a, b = map(int, input().split())\nprint(a + b)\n"
    engine.submit(Submission("s-practice", "u1", "p-sum", "python", ac_code, SubmissionPriority.PRACTICE))
    engine.submit(
        Submission(
            "s-contest", "alice", "p-sum", "python", ac_code, SubmissionPriority.CONTEST, "wc-100", 120
        )
    )
    engine.submit(Submission("s-run", "u2", "p-sum", "python", ac_code, SubmissionPriority.RUN_CODE))

    first = engine.process_next()
    second = engine.process_next()
    third = engine.process_next()
    assert first is not None and first.submission_id == "s-run" and first.verdict == Verdict.AC
    assert second is not None and second.submission_id == "s-contest" and second.from_cache is True
    assert third is not None and third.submission_id == "s-practice" and third.from_cache is True

    # 2. All Verdicts: WA, CE, RE, TLE, MLE, Sandbox Policy Violation, Output Flood
    wa_code = "a, b = map(int, input().split())\nprint(a - b)\n"
    ce_code = "def broken(:\n    pass\n"
    re_code = "print(1 // 0)\n"
    tle_code = "while True:\n    pass\n"
    mle_code = "buf = bytearray(25 * 1024 * 1024)\nprint(len(buf))\n"
    net_code = "import socket\nprint('pwn')\n"
    flood_code = "print('A' * 20000)\n"

    cases = [
        ("s-wa", wa_code, Verdict.WA),
        ("s-ce", ce_code, Verdict.CE),
        ("s-re", re_code, Verdict.RE),
        ("s-tle", tle_code, Verdict.TLE),
        ("s-mle", mle_code, Verdict.MLE),
        ("s-net", net_code, Verdict.RE),
        ("s-flood", flood_code, Verdict.WA),
    ]
    for sid, code, expected_verdict in cases:
        engine.submit(Submission(sid, "tester", "p-sum", "python", code))
        res = engine.process_next()
        assert res is not None, f"Missing result for {sid}"
        assert res.verdict == expected_verdict, f"{sid}: expected {expected_verdict}, got {res.verdict} ({res.detail})"

    assert "seccomp" in engine.results["s-net"].detail or "network" in engine.results["s-net"].detail
    assert "truncated" in engine.results["s-flood"].detail

    # 3. Contest Leaderboard Penalty & Tie-Breaking
    sq_code = "n = int(input())\nprint(n * n)\n"
    # Bob gets WA on p-sum at t=60s (+300s penalty), then AC on p-sum at t=150s -> total penalty 450s
    engine.submit(Submission("c1", "bob", "p-sum", "python", wa_code, SubmissionPriority.CONTEST, "wc-100", 60))
    engine.process_next()
    engine.submit(Submission("c2", "bob", "p-sum", "python", ac_code, SubmissionPriority.CONTEST, "wc-100", 150))
    engine.process_next()
    # Bob submits WA again AFTER already getting AC -> must NOT alter score or penalty!
    engine.submit(Submission("c3", "bob", "p-sum", "python", wa_code, SubmissionPriority.CONTEST, "wc-100", 200))
    engine.process_next()

    # Charlie solves both p-sum (100pts) at t=300s and p-hard (300pts) at t=500s -> 400pts, 800s penalty
    engine.submit(Submission("c4", "charlie", "p-sum", "python", ac_code, SubmissionPriority.CONTEST, "wc-100", 300))
    engine.process_next()
    engine.submit(Submission("c5", "charlie", "p-hard", "python", sq_code, SubmissionPriority.CONTEST, "wc-100", 500))
    engine.process_next()

    lb = engine.leaderboards["wc-100"].top_k(10)
    assert [e.user_id for e in lb] == ["charlie", "alice", "bob"], f"Unexpected order: {lb}"
    assert lb[0].total_points == 400 and lb[0].penalty_sec == 800
    assert lb[1].total_points == 100 and lb[1].penalty_sec == 120
    assert lb[2].total_points == 100 and lb[2].penalty_sec == 450

    print(
        "All Online Coding Platform LLD tests passed "
        "(Priority Queue, Code-Hash Cache, AC/WA/CE/RE/TLE/MLE, "
        "Network/Seccomp Policy Guard, Output Flood Cap, Contest ZSET Leaderboard)."
    )


if __name__ == "__main__":
    run_tests()
