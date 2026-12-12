"""Wire format for River Streams.

Frame layout (all integers big-endian)::

    offset  size  field
    0       2     magic "RV"
    2       1     version (u8, currently 1)
    3       1     type (u8, one of the HELLO..PONG constants)
    4       4     stream_id (u32)
    8       8     seq (u64)
    16      1     quality (u8, degradation level 0..3 for DATA)
    17      4     payload_len (u32)
    21      N     payload bytes

Payload conventions:
    CREDIT   u32 BE additional credits (1 credit = 1 DATA frame)
    QUALITY  u8 requested quality level
    DATA     opaque bytes
    others   opaque / empty

``Frame.decode`` returns ``(frame, bytes_consumed)`` so a stream buffer can
hold several concatenated frames. It raises :class:`FrameError` on bad
magic, unsupported version, unknown type, or truncation. Truncation raises
the subclass :class:`IncompleteFrameError`, which a stream reader can catch
to mean "wait for more bytes" while other ``FrameError``\\ s are fatal.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

MAGIC = b"RV"
VERSION = 1

HELLO = 1
DATA = 2
CREDIT = 3
QUALITY = 4
BYE = 5
PING = 6
PONG = 7

FRAME_TYPES = frozenset({HELLO, DATA, CREDIT, QUALITY, BYE, PING, PONG})
TYPE_NAMES = {
    HELLO: "HELLO",
    DATA: "DATA",
    CREDIT: "CREDIT",
    QUALITY: "QUALITY",
    BYE: "BYE",
    PING: "PING",
    PONG: "PONG",
}

_HEADER = struct.Struct(">2sBBIQBI")
HEADER_SIZE = _HEADER.size  # 21
_MAX_U32 = 0xFFFFFFFF
_MAX_U64 = 0xFFFFFFFFFFFFFFFF


class FrameError(ValueError):
    """A frame could not be encoded or decoded."""


class IncompleteFrameError(FrameError):
    """The buffer does not yet hold a complete frame (truncation)."""


def _check_range(name: str, value: int, maximum: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise FrameError(f"{name} must be an int, got {type(value).__name__}")
    if not 0 <= value <= maximum:
        raise FrameError(f"{name}={value} out of range 0..{maximum}")


@dataclass(frozen=True)
class Frame:
    """One River Streams frame.

    ``type`` is one of HELLO/DATA/CREDIT/QUALITY/BYE/PING/PONG.
    ``quality`` is the sender's degradation level (0..3) for DATA frames
    and conventionally 0 for control frames; the wire field is a u8.
    """

    type: int
    stream_id: int = 0
    seq: int = 0
    quality: int = 0
    payload: bytes = b""

    def __post_init__(self) -> None:
        if self.type not in FRAME_TYPES:
            raise FrameError(f"unknown frame type {self.type!r}")
        _check_range("stream_id", self.stream_id, _MAX_U32)
        _check_range("seq", self.seq, _MAX_U64)
        _check_range("quality", self.quality, 0xFF)
        if not isinstance(self.payload, (bytes, bytearray, memoryview)):
            raise FrameError(
                f"payload must be bytes-like, got {type(self.payload).__name__}"
            )
        payload = bytes(self.payload)
        if len(payload) > _MAX_U32:
            raise FrameError("payload too large for u32 length field")
        object.__setattr__(self, "payload", payload)

    @property
    def type_name(self) -> str:
        return TYPE_NAMES[self.type]

    def encode(self) -> bytes:
        """Serialise to wire bytes."""
        header = _HEADER.pack(
            MAGIC,
            VERSION,
            self.type,
            self.stream_id,
            self.seq,
            self.quality,
            len(self.payload),
        )
        return header + self.payload

    @classmethod
    def decode(cls, data: bytes) -> tuple[Frame, int]:
        """Decode one frame from the front of ``data``.

        Returns ``(frame, bytes_consumed)``; trailing bytes belong to the
        next frame. Raises :class:`IncompleteFrameError` if ``data`` is a
        truncated frame, and :class:`FrameError` for bad magic, an
        unsupported version, or an unknown type.
        """
        data = bytes(data)
        if len(data) < HEADER_SIZE:
            # A short buffer whose prefix already contradicts the magic is
            # malformed, not merely incomplete.
            if data[:2] != MAGIC[: len(data)]:
                raise FrameError(f"bad magic {data[:2]!r}")
            raise IncompleteFrameError(
                f"truncated header: {len(data)} of {HEADER_SIZE} bytes"
            )
        magic, version, ftype, stream_id, seq, quality, payload_len = (
            _HEADER.unpack_from(data)
        )
        if magic != MAGIC:
            raise FrameError(f"bad magic {magic!r}")
        if version != VERSION:
            raise FrameError(f"unsupported version {version}, expected {VERSION}")
        if ftype not in FRAME_TYPES:
            raise FrameError(f"unknown frame type {ftype}")
        total = HEADER_SIZE + payload_len
        if len(data) < total:
            raise IncompleteFrameError(
                f"truncated payload: {len(data) - HEADER_SIZE} of "
                f"{payload_len} bytes"
            )
        frame = cls(
            type=ftype,
            stream_id=stream_id,
            seq=seq,
            quality=quality,
            payload=data[HEADER_SIZE:total],
        )
        return frame, total

    # -- payload helpers -------------------------------------------------

    @classmethod
    def make_credit(cls, credits: int, stream_id: int = 0) -> Frame:
        """Build a CREDIT frame granting ``credits`` additional DATA frames."""
        _check_range("credits", credits, _MAX_U32)
        return cls(
            type=CREDIT, stream_id=stream_id, payload=struct.pack(">I", credits)
        )

    def credit_amount(self) -> int:
        """Credits granted by a CREDIT frame."""
        if self.type != CREDIT:
            raise FrameError(f"credit_amount() on {self.type_name} frame")
        if len(self.payload) != 4:
            raise FrameError(
                f"CREDIT payload must be 4 bytes, got {len(self.payload)}"
            )
        return struct.unpack(">I", self.payload)[0]

    @classmethod
    def make_quality(cls, level: int, stream_id: int = 0) -> Frame:
        """Build a QUALITY frame requesting degradation ``level`` (0..3)."""
        _check_range("level", level, 0xFF)
        return cls(type=QUALITY, stream_id=stream_id, payload=bytes([level]))

    def quality_level(self) -> int:
        """Requested level carried by a QUALITY frame."""
        if self.type != QUALITY:
            raise FrameError(f"quality_level() on {self.type_name} frame")
        if len(self.payload) != 1:
            raise FrameError(
                f"QUALITY payload must be 1 byte, got {len(self.payload)}"
            )
        return self.payload[0]


__all__ = [
    "MAGIC",
    "VERSION",
    "HELLO",
    "DATA",
    "CREDIT",
    "QUALITY",
    "BYE",
    "PING",
    "PONG",
    "FRAME_TYPES",
    "TYPE_NAMES",
    "HEADER_SIZE",
    "Frame",
    "FrameError",
    "IncompleteFrameError",
]
