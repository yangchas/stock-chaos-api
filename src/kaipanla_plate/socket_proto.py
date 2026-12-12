"""Public stateless socket framing, mTLS, and protobuf codec facade for Kaipanla streams."""

from __future__ import annotations

from ._challenge.native.kaipanla_guest_challenge import (
    HEARTBEAT_PACKET,
    SERVER_HOST,
    SERVER_PORT,
    TLS_SNI,
    auth_request,
    decrypt_packet_body,
    encode_da_ban_stock_list_request,
    encode_kline_history_request,
    encode_limit_up_ladder_request,
    encode_realtime_lhb_request,
    load_mtls_context,
    make_packet,
    parse_da_ban_stock_list_response,
    parse_limit_up_ladder_response,
    parse_proto,
    parse_stock_detail_response,
    pb_string,
    read_packet,
)

PROTOCOL_API_VERSION = "1"

__all__ = [
    "HEARTBEAT_PACKET",
    "PROTOCOL_API_VERSION",
    "SERVER_HOST",
    "SERVER_PORT",
    "TLS_SNI",
    "auth_request",
    "decrypt_packet_body",
    "encode_da_ban_stock_list_request",
    "encode_kline_history_request",
    "encode_limit_up_ladder_request",
    "encode_realtime_lhb_request",
    "load_mtls_context",
    "make_packet",
    "parse_da_ban_stock_list_response",
    "parse_limit_up_ladder_response",
    "parse_proto",
    "parse_stock_detail_response",
    "pb_string",
    "read_packet",
]
