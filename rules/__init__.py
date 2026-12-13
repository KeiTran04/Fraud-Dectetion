"""Fraud rules as plain Python. No Flink import here on purpose: this is the
part that must be testable in 0.2s without a cluster."""
from .alert import RULE_LATE, RULE_R1, RULE_R2, build_alert
from .r1 import R1SmallToLarge
from .r2 import R2Velocity

__all__ = [
    "RULE_LATE",
    "RULE_R1",
    "RULE_R2",
    "R1SmallToLarge",
    "R2Velocity",
    "build_alert",
]
