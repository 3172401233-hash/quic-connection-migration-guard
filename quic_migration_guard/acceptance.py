from __future__ import annotations

import time
from typing import Any

from .simulator import (
    BUFFER_BUDGET_BYTES,
    P99_INCREASE_LIMIT,
    RECOVERY_LIMIT_S,
    RECOVERY_SUCCESS_FLOOR,
    THROUGHPUT_FLOOR,
    run_compound_scenario,
    run_concurrency_stress,
    run_performance_benchmark,
    run_recovery_suite,
)


def _check(name: str, ok: bool, detail: Any) -> dict[str, Any]:
    return {"name": name, "ok": bool(ok), "detail": detail}


def run_acceptance(quick: bool = False, seed: int = 76301) -> dict[str, Any]:
    started = time.perf_counter()

    narrative = run_compound_scenario(quick=True, seed=seed)

    if quick:
        recovery = run_recovery_suite(episodes=10, seed=seed)
        performance = run_performance_benchmark(
            rounds=2, seed=seed, workload_bytes=262_144
        )
        concurrency = run_concurrency_stress(
            workers=4, duplicates_per_worker=50, seed=seed
        )
    else:
        recovery = run_recovery_suite(episodes=80, seed=seed)
        performance = run_performance_benchmark(
            rounds=5, seed=seed, workload_bytes=1_048_576
        )
        concurrency = run_concurrency_stress(
            workers=8, duplicates_per_worker=250, seed=seed
        )

    checks: list[dict[str, Any]] = list(narrative["checks"])

    checks.append(
        _check(
            "randomized double-migration/restart recovery suite passes",
            recovery["passed"],
            {
                "episodes": recovery["episodes"],
                "recovered": recovery["recovered"],
                "success_rate": recovery["success_rate"],
                "failure_count": len(recovery["failures"]),
            },
        )
    )
    checks.append(
        _check(
            f"unfinished-stream recovery success >= {RECOVERY_SUCCESS_FLOOR:.0%}",
            recovery["success_rate"] >= RECOVERY_SUCCESS_FLOOR,
            {
                "success_rate": recovery["success_rate"],
                "floor": RECOVERY_SUCCESS_FLOOR,
                "recovered": recovery["recovered"],
                "episodes": recovery["episodes"],
            },
        )
    )
    checks.append(
        _check(
            f"maximum recovery time <= {RECOVERY_LIMIT_S:.0f}s",
            recovery["recovery_max_s"] <= RECOVERY_LIMIT_S,
            {
                "recovery_max_s": recovery["recovery_max_s"],
                "recovery_p95_s": recovery["recovery_p95_s"],
                "limit_s": RECOVERY_LIMIT_S,
            },
        )
    )
    checks.append(
        _check(
            "randomized chaos has no conflicting replay and bounded buffers",
            recovery["aggregate"]["conflicting_replays"] == 0
            and recovery["buffer_within_budget"],
            {
                "aggregate": recovery["aggregate"],
                "buffer_budget_bytes": BUFFER_BUDGET_BYTES,
            },
        )
    )
    checks.append(
        _check(
            f"paired migration/restart throughput >= {THROUGHPUT_FLOOR:.0%} baseline",
            performance["passed"]
            and performance["median_throughput_ratio"] >= THROUGHPUT_FLOOR,
            {
                "median_ratio": performance["median_throughput_ratio"],
                "worst_ratio": performance["worst_throughput_ratio"],
                "floor": THROUGHPUT_FLOOR,
                "rounds": performance["rounds_detail"],
            },
        )
    )
    checks.append(
        _check(
            f"paired migration/restart P99 increase <= {P99_INCREASE_LIMIT:.0%}",
            performance["median_p99_ratio"] <= 1.0 + P99_INCREASE_LIMIT,
            {
                "median_ratio": performance["median_p99_ratio"],
                "worst_ratio": performance["worst_p99_ratio"],
                "limit_ratio": 1.0 + P99_INCREASE_LIMIT,
                "rounds": performance["rounds_detail"],
            },
        )
    )
    checks.append(
        _check(
            "concurrent workers submit each application frame exactly once",
            concurrency["passed"],
            concurrency,
        )
    )

    passed = all(check["ok"] for check in checks)
    return {
        "task": "quic-connection-migration-guard",
        "seed": seed,
        "quick": quick,
        "passed": passed,
        "duration_s": time.perf_counter() - started,
        "gates": {
            "recovery_limit_s": RECOVERY_LIMIT_S,
            "recovery_success_floor": RECOVERY_SUCCESS_FLOOR,
            "throughput_floor": THROUGHPUT_FLOOR,
            "p99_increase_limit": P99_INCREASE_LIMIT,
            "buffer_budget_bytes": BUFFER_BUDGET_BYTES,
        },
        "checks": checks,
        "narrative": narrative,
        "recovery_suite": recovery,
        "performance_benchmark": performance,
        "concurrency_stress": concurrency,
    }
