"""Public facade for page monotonicity, exhibit validity, and revision rule verification."""

from .contracts import (
    GuardConfig,
    GuardVerdict,
    GuardViolation,
    VerdictStatus,
    ViolationCode,
)
from .service import AnchorConsistencyGuard

__all__ = [
    "AnchorConsistencyGuard",
    "GuardConfig",
    "GuardVerdict",
    "GuardViolation",
    "VerdictStatus",
    "ViolationCode",
]
