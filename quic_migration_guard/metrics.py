from __future__ import annotations

import threading
from collections import defaultdict
from typing import Iterable


def percentile(samples: Iterable[float], quantile: float) -> float:
    values = sorted(float(value) for value in samples)
    if not values:
        return 0.0
    if quantile <= 0:
        return values[0]
    if quantile >= 1:
        return values[-1]
    position = (len(values) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    fraction = position - lower
    return values[lower] * (1.0 - fraction) + values[upper] * fraction


class ThreadSafeCounters:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._values: dict[str, int] = defaultdict(int)

    def increment(self, name: str, amount: int = 1) -> int:
        with self._lock:
            self._values[name] += amount
            return self._values[name]

    def add(self, values: dict[str, int]) -> None:
        with self._lock:
            for name, amount in values.items():
                self._values[name] += amount

    def get(self, name: str) -> int:
        with self._lock:
            return self._values[name]

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._values)


class BufferMonitor:
    def __init__(self, budget_bytes: int) -> None:
        self.budget_bytes = budget_bytes
        self._lock = threading.RLock()
        self._categories: dict[str, int] = defaultdict(int)
        self._paths: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.high_water_bytes = 0
        self.path_high_water: dict[str, int] = defaultdict(int)

    def reserve(self, category: str, path_id: str, bytes_count: int) -> None:
        with self._lock:
            self._categories[category] += bytes_count
            self._paths[path_id][category] += bytes_count
            total = sum(self._categories.values())
            self.high_water_bytes = max(self.high_water_bytes, total)
            path_total = sum(self._paths[path_id].values())
            self.path_high_water[path_id] = max(self.path_high_water.get(path_id, 0), path_total)
            if total > self.budget_bytes:
                raise BufferBudgetExceeded(total, self.budget_bytes)

    def release(self, category: str, path_id: str, bytes_count: int) -> None:
        with self._lock:
            self._categories[category] = max(0, self._categories[category] - bytes_count)
            self._paths[path_id][category] = max(0, self._paths[path_id][category] - bytes_count)

    def total_bytes(self) -> int:
        with self._lock:
            return sum(self._categories.values())

    def by_category(self) -> dict[str, int]:
        with self._lock:
            return dict(self._categories)

    def by_path(self) -> dict[str, dict[str, int]]:
        with self._lock:
            return {path: dict(categories) for path, categories in self._paths.items()}

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "budget_bytes": self.budget_bytes,
                "current_bytes": sum(self._categories.values()),
                "high_water_bytes": self.high_water_bytes,
                "categories": dict(self._categories),
                "paths": {path: dict(categories) for path, categories in self._paths.items()},
                "path_high_water_bytes": dict(self.path_high_water),
            }


class BufferBudgetExceeded(RuntimeError):
    def __init__(self, used: int, budget: int) -> None:
        super().__init__(f"buffer budget exceeded: {used} > {budget}")
        self.used = used
        self.budget = budget
