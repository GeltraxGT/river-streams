"""River Streams: backpressure-native streaming primitives.

Credits, quality degradation, tributary merging and adaptive chunking
as first-class protocol primitives. See CONTRACT.md and the module
docstrings in river.frames / river.flow / river.merge / river.peer for
the finalised Slice A API signatures.
"""

from .flow import (
    MAX_LEVEL,
    MIN_LEVEL,
    SAMPLING_DIVISORS,
    AdaptiveChunker,
    CreditWindow,
    DegradationController,
    QualityLevel,
    clamp_level,
)
from .frames import (
    BYE,
    CREDIT,
    DATA,
    FRAME_TYPES,
    HEADER_SIZE,
    HELLO,
    MAGIC,
    PING,
    PONG,
    QUALITY,
    TYPE_NAMES,
    VERSION,
    Frame,
    FrameError,
    IncompleteFrameError,
)
from .merge import TributaryMerger
from .peer import Handler, RiverClient, RiverConnection, RiverServer

__all__ = [
    # frames
    "MAGIC",
    "VERSION",
    "HEADER_SIZE",
    "HELLO",
    "DATA",
    "CREDIT",
    "QUALITY",
    "BYE",
    "PING",
    "PONG",
    "FRAME_TYPES",
    "TYPE_NAMES",
    "Frame",
    "FrameError",
    "IncompleteFrameError",
    # flow
    "SAMPLING_DIVISORS",
    "MIN_LEVEL",
    "MAX_LEVEL",
    "CreditWindow",
    "QualityLevel",
    "DegradationController",
    "AdaptiveChunker",
    "clamp_level",
    # merge
    "TributaryMerger",
    # peer
    "Handler",
    "RiverConnection",
    "RiverClient",
    "RiverServer",
]
