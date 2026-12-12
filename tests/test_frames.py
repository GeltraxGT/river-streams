import struct
import unittest

from river.frames import (
    BYE,
    CREDIT,
    DATA,
    HEADER_SIZE,
    HELLO,
    MAGIC,
    PING,
    PONG,
    QUALITY,
    VERSION,
    Frame,
    FrameError,
    IncompleteFrameError,
)


class TestFrameRoundTrip(unittest.TestCase):
    def test_round_trip_all_types(self):
        for ftype in (HELLO, DATA, CREDIT, QUALITY, BYE, PING, PONG):
            frame = Frame(type=ftype, stream_id=7, seq=42, quality=2, payload=b"abc")
            decoded, consumed = Frame.decode(frame.encode())
            self.assertEqual(decoded, frame)
            self.assertEqual(consumed, len(frame.encode()))

    def test_wire_layout(self):
        frame = Frame(type=DATA, stream_id=0x01020304, seq=5, quality=3, payload=b"xy")
        wire = frame.encode()
        self.assertEqual(wire[:2], MAGIC)
        self.assertEqual(wire[2], VERSION)
        self.assertEqual(wire[3], DATA)
        self.assertEqual(struct.unpack(">I", wire[4:8])[0], 0x01020304)
        self.assertEqual(struct.unpack(">Q", wire[8:16])[0], 5)
        self.assertEqual(wire[16], 3)
        self.assertEqual(struct.unpack(">I", wire[17:21])[0], 2)
        self.assertEqual(wire[HEADER_SIZE:], b"xy")
        self.assertEqual(HEADER_SIZE, 21)

    def test_empty_and_binary_payloads(self):
        for payload in (b"", b"\x00\xff\xfe" * 100, bytes(range(256))):
            frame = Frame(type=DATA, stream_id=1, seq=0, payload=payload)
            decoded, _ = Frame.decode(frame.encode())
            self.assertEqual(decoded.payload, payload)

    def test_concatenated_frames_decode_one_at_a_time(self):
        frames = [
            Frame(type=HELLO),
            Frame(type=DATA, stream_id=1, seq=0, payload=b"one"),
            Frame(type=DATA, stream_id=1, seq=1, payload=b"two"),
        ]
        buffer = b"".join(f.encode() for f in frames)
        decoded = []
        while buffer:
            frame, consumed = Frame.decode(buffer)
            decoded.append(frame)
            buffer = buffer[consumed:]
        self.assertEqual(decoded, frames)

    def test_defaults(self):
        frame = Frame(type=PING)
        self.assertEqual((frame.stream_id, frame.seq, frame.quality, frame.payload),
                         (0, 0, 0, b""))

    def test_credit_and_quality_helpers(self):
        credit = Frame.make_credit(1234, stream_id=9)
        decoded, _ = Frame.decode(credit.encode())
        self.assertEqual(decoded.type, CREDIT)
        self.assertEqual(decoded.credit_amount(), 1234)
        self.assertEqual(decoded.stream_id, 9)

        quality = Frame.make_quality(2)
        decoded, _ = Frame.decode(quality.encode())
        self.assertEqual(decoded.type, QUALITY)
        self.assertEqual(decoded.quality_level(), 2)


class TestFrameMalformed(unittest.TestCase):
    def test_bad_magic_rejected(self):
        wire = bytearray(Frame(type=DATA, payload=b"x").encode())
        wire[0:2] = b"XX"
        with self.assertRaises(FrameError):
            Frame.decode(bytes(wire))

    def test_bad_magic_short_buffer_rejected_not_incomplete(self):
        with self.assertRaises(FrameError) as ctx:
            Frame.decode(b"ZZ")
        self.assertNotIsInstance(ctx.exception, IncompleteFrameError)

    def test_bad_version_rejected(self):
        wire = bytearray(Frame(type=DATA, payload=b"x").encode())
        wire[2] = VERSION + 1
        with self.assertRaises(FrameError):
            Frame.decode(bytes(wire))

    def test_unknown_type_rejected(self):
        wire = bytearray(Frame(type=DATA, payload=b"x").encode())
        wire[3] = 99
        with self.assertRaises(FrameError):
            Frame.decode(bytes(wire))

    def test_truncated_header_is_incomplete(self):
        wire = Frame(type=DATA, payload=b"hello").encode()
        for cut in (0, 1, 2, HEADER_SIZE - 1):
            with self.assertRaises(IncompleteFrameError):
                Frame.decode(wire[:cut])

    def test_truncated_payload_is_incomplete(self):
        wire = Frame(type=DATA, payload=b"hello").encode()
        with self.assertRaises(IncompleteFrameError):
            Frame.decode(wire[:-1])

    def test_incomplete_is_a_frame_error(self):
        self.assertTrue(issubclass(IncompleteFrameError, FrameError))

    def test_constructor_validation(self):
        with self.assertRaises(FrameError):
            Frame(type=99)
        with self.assertRaises(FrameError):
            Frame(type=DATA, stream_id=-1)
        with self.assertRaises(FrameError):
            Frame(type=DATA, stream_id=2**32)
        with self.assertRaises(FrameError):
            Frame(type=DATA, seq=-1)
        with self.assertRaises(FrameError):
            Frame(type=DATA, quality=256)
        with self.assertRaises(FrameError):
            Frame(type=DATA, payload="not bytes")  # type: ignore[arg-type]

    def test_payload_helpers_reject_wrong_type_and_size(self):
        with self.assertRaises(FrameError):
            Frame(type=DATA, payload=b"\x00\x00\x00\x01").credit_amount()
        with self.assertRaises(FrameError):
            Frame(type=CREDIT, payload=b"\x00\x01").credit_amount()
        with self.assertRaises(FrameError):
            Frame(type=QUALITY, payload=b"\x01\x02").quality_level()


if __name__ == "__main__":
    unittest.main()
