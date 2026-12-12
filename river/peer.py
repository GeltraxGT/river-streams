"""asyncio TCP peer: RiverServer / RiverClient over the frame protocol.

Finalised API (Slice A)::

    server = RiverServer(handler, initial_credits=16)
    await server.serve("127.0.0.1", 0)     # binds, returns immediately
    server.port                            # actual bound port
    await server.close()

    client = RiverClient(on_frame=handler, initial_credits=16)
    await client.connect("127.0.0.1", server.port)
    sent = await client.send_data(stream_id=1, payload=b"...")
    await client.grant_credits(8)          # let the peer send 8 more DATA
    await client.set_quality(2)            # degrade own sending, notify peer
    await client.request_quality(1)        # ask the peer to degrade
    await client.ping()
    client.stats                           # dict, see below
    await client.close()

A handler is ``handler(frame, connection)`` (a one-argument
``handler(frame)`` also works); it may be sync or async. The server
handler runs for every frame received from a client; the client
``on_frame`` runs for every frame received from the server. Protocol
frames are also acted on internally before the handler runs: CREDIT
grants the local send window, QUALITY sets the local degradation level,
PING is answered with PONG, and (server side) the first HELLO is
answered with HELLO plus ``initial_credits`` CREDIT. Symmetrically the
client sends HELLO plus its own ``initial_credits`` CREDIT on connect,
so ``initial_credits`` always means "DATA frames the peer may send me
before asking for more". Set it to 0 to grant credit only explicitly
via ``connection.grant_credits(n)`` from a handler.

``send_data(stream_id, payload, wait_for_credit=True, timeout=None)``
assigns the next per-stream sequence number, then:
  * if the degradation controller's sampling drops this seq, counts
    ``dropped_degraded`` and returns False without touching credit;
  * elif no credit is held and ``wait_for_credit`` is False, counts
    ``dropped_no_credit`` and returns False;
  * else waits for one credit (counting ``credits_waited`` if it had
    to wait; ``timeout`` bounds the wait and raises ``TimeoutError``),
    consumes it, sends the DATA frame, and returns True.
A dropped or timed-out attempt still consumes its sequence number, so
sampling patterns and receiver-visible gaps stay honest.

``stats`` keys: ``sent``, ``received`` (DATA frames), ``frames_received``,
``dropped_degraded``, ``dropped_no_credit``, ``credits_waited`` (send
calls that blocked on credit), ``credits_received``, ``credits_granted``,
``protocol_errors``. ``RiverServer.stats`` aggregates its connections.

Control frames (HELLO/CREDIT/QUALITY/BYE/PING/PONG) carry seq 0 and do
not consume credit. Malformed bytes close the connection and count a
protocol error; a merely incomplete frame waits for more bytes.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from .flow import CreditWindow, DegradationController, clamp_level
from .frames import (
    BYE,
    CREDIT,
    DATA,
    HELLO,
    PING,
    PONG,
    QUALITY,
    Frame,
    FrameError,
    IncompleteFrameError,
)

Handler = Callable[..., Awaitable[None] | None]

_STATS_KEYS = (
    "sent",
    "received",
    "frames_received",
    "dropped_degraded",
    "dropped_no_credit",
    "credits_waited",
    "credits_received",
    "credits_granted",
    "protocol_errors",
)


def _fresh_stats() -> dict[str, int]:
    return {key: 0 for key in _STATS_KEYS}


async def _call_handler(handler: Handler, frame: Frame, conn: "RiverConnection") -> None:
    try:
        params = inspect.signature(handler).parameters
        takes_conn = len(
            [
                p
                for p in params.values()
                if p.kind
                in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD, p.VAR_POSITIONAL)
            ]
        ) >= 2
    except (TypeError, ValueError):
        takes_conn = True
    result = handler(frame, conn) if takes_conn else handler(frame)
    if inspect.isawaitable(result):
        await result


class RiverConnection:
    """One end of a River TCP connection (both client and server side)."""

    def __init__(
        self,
        handler: Handler | None = None,
        *,
        initial_credits: int = 16,
        degradation_level: int = 0,
        is_server: bool = False,
    ) -> None:
        if initial_credits < 0:
            raise ValueError(f"initial_credits must be >= 0: {initial_credits!r}")
        self.handler = handler
        self.initial_credits = initial_credits
        self.is_server = is_server
        self.credits = CreditWindow(0)  # outbound DATA allowance
        self.degradation = DegradationController(degradation_level)
        self.stats: dict[str, int] = _fresh_stats()
        self.peername: Any = None
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._write_lock: asyncio.Lock | None = None
        self._reader_task: asyncio.Task | None = None
        self._seq_by_stream: dict[int, int] = {}
        self._hello_answered = False
        self._closed = False
        self._on_close: Callable[["RiverConnection"], None] | None = None

    # -- lifecycle -------------------------------------------------------

    @property
    def closed(self) -> bool:
        return self._closed

    def _attach(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._write_lock = asyncio.Lock()
        self.peername = writer.get_extra_info("peername")
        self._reader_task = asyncio.get_running_loop().create_task(self._read_loop())

    async def close(self, *, send_bye: bool = True) -> None:
        """Close the connection, optionally sending BYE first."""
        if self._closed:
            return
        self._closed = True
        if send_bye and self._writer is not None and not self._writer.is_closing():
            try:
                await self._write_frame(Frame(type=BYE))
            except (ConnectionError, RuntimeError):
                pass
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except (ConnectionError, RuntimeError):
                pass
        task = self._reader_task
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if self._on_close is not None:
            self._on_close(self)

    # -- sending ---------------------------------------------------------

    async def _write_frame(self, frame: Frame) -> None:
        if self._writer is None or self._write_lock is None:
            raise ConnectionError("connection is not established")
        async with self._write_lock:
            self._writer.write(frame.encode())
            await self._writer.drain()

    async def send_frame(self, frame: Frame) -> None:
        """Send a raw frame (bypasses credit/degradation; for control)."""
        await self._write_frame(frame)

    async def send_data(
        self,
        stream_id: int,
        payload: bytes,
        *,
        wait_for_credit: bool = True,
        timeout: float | None = None,
    ) -> bool:
        """Send one DATA sample respecting degradation and credits.

        Returns True if sent, False if dropped by degradation sampling
        or (with ``wait_for_credit=False``) for lack of credit.
        """
        seq = self._seq_by_stream.get(stream_id, 0)
        self._seq_by_stream[stream_id] = seq + 1
        if not self.degradation.should_send(seq):
            self.stats["dropped_degraded"] += 1
            return False
        if self.credits.available == 0:
            if not wait_for_credit:
                self.stats["dropped_no_credit"] += 1
                return False
            self.stats["credits_waited"] += 1
            if timeout is None:
                await self.credits.acquire(1)
            else:
                await asyncio.wait_for(self.credits.acquire(1), timeout)
        else:
            # No await since the check, so this cannot fail.
            assert self.credits.try_consume(1)
        await self._write_frame(
            Frame(
                type=DATA,
                stream_id=stream_id,
                seq=seq,
                quality=self.degradation.level,
                payload=bytes(payload),
            )
        )
        self.stats["sent"] += 1
        return True

    async def grant_credits(self, n: int, stream_id: int = 0) -> None:
        """Grant the peer ``n`` more DATA frames of credit."""
        if n < 0:
            raise ValueError(f"credits must be >= 0: {n!r}")
        if n == 0:
            return
        await self._write_frame(Frame.make_credit(n, stream_id=stream_id))
        self.stats["credits_granted"] += n

    async def set_quality(self, level: int, stream_id: int = 0) -> int:
        """Set own degradation level (clamped 0..3) and notify the peer."""
        new_level = self.degradation.set_level(level)
        await self._write_frame(Frame.make_quality(new_level, stream_id=stream_id))
        return new_level

    async def request_quality(self, level: int, stream_id: int = 0) -> None:
        """Ask the peer to degrade to ``level`` (clamped 0..3)."""
        await self._write_frame(
            Frame.make_quality(clamp_level(level), stream_id=stream_id)
        )

    async def ping(self, stream_id: int = 0) -> None:
        await self._write_frame(Frame(type=PING, stream_id=stream_id))

    # -- receiving -------------------------------------------------------

    async def _read_loop(self) -> None:
        assert self._reader is not None
        buffer = bytearray()
        try:
            while not self._closed:
                chunk = await self._reader.read(65536)
                if not chunk:
                    break  # EOF
                buffer.extend(chunk)
                while buffer:
                    try:
                        frame, consumed = Frame.decode(bytes(buffer))
                    except IncompleteFrameError:
                        break  # wait for the rest of this frame
                    except FrameError:
                        self.stats["protocol_errors"] += 1
                        return
                    del buffer[:consumed]
                    await self._handle_frame(frame)
                    if self._closed:
                        return
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            if not self._closed:
                # Peer went away or sent garbage: tear down without BYE.
                self._closed = True
                if self._writer is not None:
                    self._writer.close()
                if self._on_close is not None:
                    self._on_close(self)

    async def _handle_frame(self, frame: Frame) -> None:
        self.stats["frames_received"] += 1
        if frame.type == DATA:
            self.stats["received"] += 1
        elif frame.type == CREDIT:
            try:
                amount = frame.credit_amount()
            except FrameError:
                self.stats["protocol_errors"] += 1
                return
            self.credits.grant(amount)
            self.stats["credits_received"] += amount
        elif frame.type == QUALITY:
            try:
                self.degradation.set_level(frame.quality_level())
            except FrameError:
                self.stats["protocol_errors"] += 1
                return
        elif frame.type == PING:
            await self._write_frame(
                Frame(type=PONG, stream_id=frame.stream_id, seq=frame.seq)
            )
        elif frame.type == HELLO and self.is_server and not self._hello_answered:
            self._hello_answered = True
            await self._write_frame(Frame(type=HELLO))
            await self.grant_credits(self.initial_credits)
        if self.handler is not None:
            await _call_handler(self.handler, frame, self)
        if frame.type == BYE:
            await self.close(send_bye=False)


class RiverClient(RiverConnection):
    """Client end: ``await client.connect(host, port)``, then send."""

    def __init__(
        self,
        on_frame: Handler | None = None,
        *,
        initial_credits: int = 16,
        degradation_level: int = 0,
    ) -> None:
        super().__init__(
            on_frame,
            initial_credits=initial_credits,
            degradation_level=degradation_level,
            is_server=False,
        )

    async def connect(
        self, host: str, port: int, on_frame: Handler | None = None
    ) -> "RiverClient":
        """Connect, send HELLO and the initial CREDIT grant; returns self."""
        if on_frame is not None:
            self.handler = on_frame
        reader, writer = await asyncio.open_connection(host, port)
        self._attach(reader, writer)
        await self._write_frame(Frame(type=HELLO))
        await self.grant_credits(self.initial_credits)
        return self

    @classmethod
    async def open(
        cls, host: str, port: int, on_frame: Handler | None = None, **kwargs: Any
    ) -> "RiverClient":
        """Construct and connect in one step."""
        client = cls(on_frame, **kwargs)
        return await client.connect(host, port)


class RiverServer:
    """Server end: ``await server.serve(host, port, handler)``.

    ``serve`` binds and returns immediately (use ``serve_forever`` to
    block); ``server.port`` is the actual bound port, so port 0 picks a
    free one. Each accepted client gets a :class:`RiverConnection`
    passed to the handler alongside every frame it sends.
    """

    def __init__(
        self,
        handler: Handler | None = None,
        *,
        initial_credits: int = 16,
        degradation_level: int = 0,
    ) -> None:
        self.handler = handler
        self.initial_credits = initial_credits
        self.degradation_level = degradation_level
        self._server: asyncio.Server | None = None
        self.connections: list[RiverConnection] = []  # every connection, ever
        self._active: set[RiverConnection] = set()

    @property
    def port(self) -> int | None:
        if self._server is None or not self._server.sockets:
            return None
        return self._server.sockets[0].getsockname()[1]

    @property
    def stats(self) -> dict[str, int]:
        total = _fresh_stats()
        for conn in self.connections:
            for key in _STATS_KEYS:
                total[key] += conn.stats[key]
        return total

    async def serve(
        self, host: str, port: int, handler: Handler | None = None
    ) -> "RiverServer":
        """Bind and start accepting; returns self without blocking."""
        if handler is not None:
            self.handler = handler
        self._server = await asyncio.start_server(self._on_client, host, port)
        return self

    # Alias matching the usual asyncio naming.
    start = serve

    async def serve_forever(self) -> None:
        if self._server is None:
            raise RuntimeError("serve() must be called before serve_forever()")
        async with self._server:
            await self._server.serve_forever()

    def _on_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn = RiverConnection(
            self.handler,
            initial_credits=self.initial_credits,
            degradation_level=self.degradation_level,
            is_server=True,
        )
        conn._on_close = self._active.discard
        self.connections.append(conn)
        self._active.add(conn)
        conn._attach(reader, writer)

    async def close(self) -> None:
        """Stop listening and close every active connection."""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for conn in list(self._active):
            await conn.close(send_bye=False)


__all__ = ["RiverConnection", "RiverClient", "RiverServer", "Handler"]
