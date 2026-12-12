import asyncio
import unittest

from river.frames import DATA, PONG
from river.peer import RiverClient, RiverServer


async def wait_until(predicate, timeout=2.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.005)
    return predicate()


class PeerTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.servers = []
        self.clients = []
        self.received = []  # DATA frames seen by the server handler
        self.server_conns = []

    async def asyncTearDown(self):
        for client in self.clients:
            await client.close()
        for server in self.servers:
            await server.close()

    async def make_server(self, initial_credits=16, handler=None):
        async def default_handler(frame, conn):
            if conn not in self.server_conns:
                self.server_conns.append(conn)
            if frame.type == DATA:
                self.received.append(frame)

        server = RiverServer(handler or default_handler,
                             initial_credits=initial_credits)
        await server.serve("127.0.0.1", 0)
        self.servers.append(server)
        return server

    async def make_client(self, server, **kwargs):
        client = RiverClient(**kwargs)
        await client.connect("127.0.0.1", server.port)
        self.clients.append(client)
        return client


class TestCreditEnforcement(PeerTestCase):
    async def test_client_sends_only_with_credit(self):
        server = await self.make_server(initial_credits=2)
        client = await self.make_client(server, initial_credits=0)

        # Wait for the server's initial grant to land.
        self.assertTrue(await wait_until(lambda: client.credits.available == 2))

        self.assertTrue(await client.send_data(1, b"one"))
        self.assertTrue(await client.send_data(1, b"two"))
        self.assertEqual(client.credits.available, 0)

        # No credit left: a non-blocking send is dropped, never sent.
        self.assertFalse(await client.send_data(1, b"three",
                                                wait_for_credit=False))
        self.assertEqual(client.stats["dropped_no_credit"], 1)
        await asyncio.sleep(0.05)
        self.assertEqual([f.payload for f in self.received], [b"one", b"two"])
        self.assertEqual(client.stats["sent"], 2)

        # Server grants one more credit; now the next send goes through.
        self.assertTrue(await wait_until(lambda: bool(self.server_conns)))
        await self.server_conns[0].grant_credits(1)
        self.assertTrue(await wait_until(lambda: client.credits.available == 1))
        self.assertTrue(await client.send_data(1, b"four"))
        self.assertTrue(await wait_until(lambda: len(self.received) == 3))
        self.assertEqual(self.received[-1].payload, b"four")

    async def test_send_waits_for_credit(self):
        server = await self.make_server(initial_credits=0)
        client = await self.make_client(server, initial_credits=0)
        await asyncio.sleep(0.05)
        self.assertEqual(client.credits.available, 0)

        send_task = asyncio.create_task(client.send_data(1, b"held"))
        await asyncio.sleep(0.05)
        self.assertFalse(send_task.done())  # blocked on credit, not sent
        self.assertEqual(self.received, [])
        self.assertEqual(client.stats["credits_waited"], 1)

        self.assertTrue(await wait_until(lambda: bool(self.server_conns)))
        await self.server_conns[0].grant_credits(1)
        self.assertTrue(await asyncio.wait_for(send_task, timeout=2))
        self.assertTrue(await wait_until(lambda: len(self.received) == 1))
        self.assertEqual(self.received[0].payload, b"held")

    async def test_send_timeout_without_credit(self):
        server = await self.make_server(initial_credits=0)
        client = await self.make_client(server, initial_credits=0)
        # asyncio.TimeoutError is a distinct class before Python 3.11.
        with self.assertRaises((TimeoutError, asyncio.TimeoutError)):
            await client.send_data(1, b"never", timeout=0.05)
        self.assertEqual(client.stats["sent"], 0)
        self.assertEqual(self.received, [])


class TestDegradationOverWire(PeerTestCase):
    async def test_degradation_drops_counted_and_sampled(self):
        server = await self.make_server(initial_credits=16)
        client = await self.make_client(server, initial_credits=0)
        self.assertTrue(await wait_until(lambda: client.credits.available == 16))

        await client.set_quality(2)  # divisor 4: keep seq 0, 4, 8, ...
        results = [await client.send_data(1, f"sample-{i}".encode())
                   for i in range(8)]
        self.assertEqual(results,
                         [True, False, False, False, True, False, False, False])
        self.assertEqual(client.stats["sent"], 2)
        self.assertEqual(client.stats["dropped_degraded"], 6)
        # Dropped samples never consumed credit.
        self.assertEqual(client.credits.available, 14)

        self.assertTrue(await wait_until(lambda: len(self.received) == 2))
        self.assertEqual([f.seq for f in self.received], [0, 4])
        self.assertEqual([f.quality for f in self.received], [2, 2])

    async def test_server_can_request_quality(self):
        server = await self.make_server(initial_credits=16)
        client = await self.make_client(server, initial_credits=0)
        self.assertTrue(await wait_until(lambda: bool(self.server_conns)))
        await self.server_conns[0].request_quality(3)
        self.assertTrue(
            await wait_until(lambda: client.degradation.level == 3))
        self.assertEqual(client.degradation.divisor, 8)


class TestPeerBasics(PeerTestCase):
    async def test_ping_pong(self):
        server = await self.make_server()
        pongs = []

        def on_frame(frame, conn):
            if frame.type == PONG:
                pongs.append(frame)

        client = await self.make_client(server, on_frame=on_frame)
        await client.ping()
        self.assertTrue(await wait_until(lambda: len(pongs) == 1))

    async def test_server_to_client_data_respects_client_credits(self):
        server = await self.make_server(initial_credits=0)
        client_frames = []

        def on_frame(frame):
            if frame.type == DATA:
                client_frames.append(frame)

        client = await self.make_client(server, on_frame=on_frame,
                                        initial_credits=1)
        self.assertTrue(await wait_until(lambda: bool(self.server_conns)))
        conn = self.server_conns[0]
        self.assertTrue(await wait_until(lambda: conn.credits.available == 1))
        self.assertTrue(await conn.send_data(5, b"downstream"))
        self.assertFalse(await conn.send_data(5, b"blocked",
                                              wait_for_credit=False))
        self.assertTrue(await wait_until(lambda: len(client_frames) == 1))
        self.assertEqual(client_frames[0].payload, b"downstream")
        self.assertEqual(client.stats["received"], 1)

        await client.grant_credits(1)
        self.assertTrue(await wait_until(lambda: conn.credits.available == 1))
        self.assertTrue(await conn.send_data(5, b"more"))
        self.assertTrue(await wait_until(lambda: len(client_frames) == 2))

    async def test_malformed_bytes_close_connection_server_survives(self):
        server = await self.make_server(initial_credits=4)
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(b"ZZ not a river frame at all........")
        await writer.drain()
        # Server counts a protocol error and drops the connection.
        self.assertTrue(await wait_until(
            lambda: server.stats["protocol_errors"] >= 1))
        writer.close()
        await writer.wait_closed()

        client = await self.make_client(server, initial_credits=0)
        self.assertTrue(await wait_until(lambda: client.credits.available == 4))
        self.assertTrue(await client.send_data(1, b"still alive"))
        self.assertTrue(await wait_until(lambda: len(self.received) == 1))

    async def test_stats_shape(self):
        server = await self.make_server()
        client = await self.make_client(server)
        for key in ("sent", "dropped_degraded", "credits_waited"):
            self.assertIn(key, client.stats)
            self.assertIn(key, server.stats)


if __name__ == "__main__":
    unittest.main()
