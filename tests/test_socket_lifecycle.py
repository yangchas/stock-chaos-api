from __future__ import annotations

import socket
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from kaipanla_plate._challenge.native import kaipanla_guest_challenge as guest


class SocketLifecycleTests(unittest.TestCase):
    def test_reader_recognizes_empty_apk_heartbeat_frame(self) -> None:
        class MemorySocket:
            def __init__(self, payload: bytes) -> None:
                self.payload = bytearray(payload)

            def recv(self, size: int) -> bytes:
                result = bytes(self.payload[:size])
                del self.payload[:size]
                return result

        packet = guest.read_packet(MemorySocket(guest.HEARTBEAT_PACKET))
        self.assertTrue(packet["heartbeat"])
        self.assertEqual(packet["kind"], 1)
        self.assertEqual(packet["length"], 0)
        self.assertIsNone(packet["command"])

    def test_reader_parses_apk_topic_push_header(self) -> None:
        class MemorySocket:
            def __init__(self, payload: bytes) -> None:
                self.payload = bytearray(payload)

            def recv(self, size: int) -> bytes:
                result = bytes(self.payload[:size])
                del self.payload[:size]
                return result

        topic = b"realtime-lhb"
        tail = (
            len(topic).to_bytes(2, "big") + topic
            + (3004).to_bytes(2, "big") + b"\x01\x00\x00"
            + b"body"
        )
        frame = b"\x60" + len(tail).to_bytes(4, "big") + tail
        packet = guest.read_packet(MemorySocket(frame))
        self.assertEqual(packet["kind"], 6)
        self.assertEqual(packet["topic"], "realtime-lhb")
        self.assertEqual(packet["command"], 3004)
        self.assertEqual(packet["body"], b"body")

    def test_wait_sends_heartbeat_and_continues_to_business_frame(self) -> None:
        client, server = socket.socketpair()
        received_ping: list[bytes] = []

        def server_peer() -> None:
            received_ping.append(server.recv(len(guest.HEARTBEAT_PACKET)))
            server.sendall(guest.HEARTBEAT_PACKET)
            time.sleep(0.03)
            server.sendall(guest.make_packet(3, 7, 3004, 0, body=b"x"))

        peer = threading.Thread(target=server_peer, daemon=True)
        peer.start()
        state = {"next_at": time.monotonic() + 0.05, "sent": 0, "received": 0}
        try:
            packet = guest.read_live_packet(client, 1.0, state)
            self.assertIsNotNone(packet)
            self.assertEqual(packet["command"], 3004)
            self.assertEqual(packet["body"], b"x")
            self.assertEqual(received_ping, [guest.HEARTBEAT_PACKET])
            self.assertEqual(state["sent"], 1)
            self.assertEqual(state["received"], 1)
        finally:
            client.close()
            server.close()
            peer.join(timeout=1)

    def test_socket_drop_reauthenticates_and_resubscribes_on_new_generation(self) -> None:
        class FakeSocket:
            closed = False

            def close(self) -> None:
                self.closed = True

        initial = FakeSocket()
        recovered = FakeSocket()
        args = SimpleNamespace(duration=10.0)
        calls: list[tuple[FakeSocket, int, bool]] = []

        def capture(sock, _harness, capture_args):
            calls.append((sock, capture_args._connection_generation, capture_args._resume_capture))
            if len(calls) == 1:
                raise EOFError("simulated server close")
            return 0

        with (
            patch.object(guest.time, "monotonic", return_value=100.0),
            patch.object(guest.time, "sleep"),
            patch.object(guest.random, "uniform", return_value=1.0),
            patch.object(guest, "connect_authenticated_socket", return_value=recovered) as reconnect,
        ):
            result = guest.run_live_capture_with_reconnect(
                initial, object(), object(), args, capture,
            )

        self.assertEqual(result, 0)
        self.assertEqual(calls, [(initial, 1, False), (recovered, 2, True)])
        reconnect.assert_called_once()
        self.assertTrue(initial.closed)
        self.assertTrue(recovered.closed)
        self.assertEqual(args.duration, 10.0)


if __name__ == "__main__":
    unittest.main()
