"""Public facade for bounded multi-docket stream intake and session isolation."""

from .contracts import (
    BackpressureError,
    DrainedSlice,
    IntakeConfig,
    IntakeSessionMetrics,
    IntakeSessionState,
    RevisionDriftEvent,
    SessionNotRegisteredError,
)
from .service import DocketStreamIntake

__all__ = [
    "BackpressureError",
    "DocketStreamIntake",
    "DrainedSlice",
    "IntakeConfig",
    "IntakeSessionMetrics",
    "IntakeSessionState",
    "RevisionDriftEvent",
    "SessionNotRegisteredError",
]
