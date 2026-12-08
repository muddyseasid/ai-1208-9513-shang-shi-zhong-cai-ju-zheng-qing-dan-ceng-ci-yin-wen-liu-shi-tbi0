"""Public facade for incremental UTF-8 decoding and strict codepoint offset tracking."""

from .contracts import (
    AnchorDecodeFault,
    AnchoredChar,
    DecodeBatch,
    DecodeFaultKind,
    DecoderConfig,
    TrackerSnapshot,
)
from .service import Utf8AnchorTracker

__all__ = [
    "AnchorDecodeFault",
    "AnchoredChar",
    "DecodeBatch",
    "DecodeFaultKind",
    "DecoderConfig",
    "TrackerSnapshot",
    "Utf8AnchorTracker",
]
