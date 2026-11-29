"""Pure alerting logic: rolling z-score anomaly detection + dedup fingerprints.

Kept dependency-free so the rules can be unit-tested without infrastructure.
"""
from __future__ import annotations

import hashlib
import math
from datetime import datetime, timezone


def rolling_zscore(current: float, baseline: list[float]) -> float:
    """Z-score of `current` against a baseline series.

    Returns 0.0 when the baseline is too short or has zero variance with
    current at/below the mean; returns a large value when variance is zero
    and current jumps above a flat baseline.
    """
    if len(baseline) < 5:
        return 0.0
    mean = sum(baseline) / len(baseline)
    variance = sum((x - mean) ** 2 for x in baseline) / len(baseline)
    std = math.sqrt(variance)
    if std == 0:
        return 999.0 if current > mean else 0.0
    return (current - mean) / std


def should_fire_threshold(count: int, threshold_value: float) -> bool:
    return count > threshold_value


def should_fire_anomaly(
    current: int, baseline: list[float], z_threshold: float, min_count: int
) -> tuple[bool, float]:
    z = rolling_zscore(float(current), baseline)
    return (z >= z_threshold and current >= min_count), z


def alert_fingerprint(tenant_id: str, rule_id: str, bucket: str) -> str:
    """Stable dedup key: same tenant + rule + time bucket = same alert."""
    raw = f"{tenant_id}:{rule_id}:{bucket}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def time_bucket(now: datetime, window_minutes: int) -> str:
    """Bucket label so repeat evaluations inside one window dedupe."""
    epoch = int(now.astimezone(timezone.utc).timestamp())
    bucket_seconds = max(60, window_minutes * 60)
    return str(epoch // bucket_seconds)
