import contextlib
import io
import unittest

import kaipanla_plate
from kaipanla_plate import auth, socket_proto


class PublicProtocolApiTests(unittest.TestCase):
    def test_version_and_exports(self) -> None:
        self.assertEqual(kaipanla_plate.__version__, "0.9.1")
        self.assertEqual(socket_proto.PROTOCOL_API_VERSION, "1")
        self.assertTrue(hasattr(kaipanla_plate, "fetch_kline_history"))
        for name in (
            "SERVER_HOST",
            "SERVER_PORT",
            "TLS_SNI",
            "HEARTBEAT_PACKET",
            "load_mtls_context",
            "make_packet",
            "read_packet",
            "auth_request",
            "decrypt_packet_body",
            "parse_proto",
            "pb_string",
            "encode_realtime_lhb_request",
            "encode_da_ban_stock_list_request",
            "encode_kline_history_request",
            "encode_limit_up_ladder_request",
            "parse_da_ban_stock_list_response",
            "parse_limit_up_ladder_response",
            "parse_stock_detail_response",
        ):
            self.assertTrue(hasattr(socket_proto, name), f"missing socket_proto.{name}")

    def test_pb_string_and_parse_proto_roundtrip(self) -> None:
        encoded = socket_proto.pb_string(1, "600519")
        parsed = dict((field, val) for field, _wt, val in socket_proto.parse_proto(encoded))
        self.assertEqual(parsed[1], b"600519")

    def test_create_auth_harness_is_silent_and_roundtrips(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            harness = auth.create_auth_harness()
            ciphertext = harness.encode_aes_gcm(b"public-api-check")
            plaintext = harness.decode_aes_gcm(ciphertext)
        self.assertEqual(plaintext, b"public-api-check")
        self.assertEqual(buf.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
