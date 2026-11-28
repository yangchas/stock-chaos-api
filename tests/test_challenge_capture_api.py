from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from kaipanla_plate.challenge import (
    fetch_limit_up_ladder,
    fetch_socket_hierarchy,
    fetch_socket_stock_boards,
    fetch_stock_detail,
)


class ImmediateProcess:
    """Write the same JSONL/raw files as the bundled protocol driver, then exit."""

    returncode = 0

    def __init__(self, command, **_kwargs):
        output = Path(command[command.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        self.output = output
        raw_index = command.index("--raw-output") if "--raw-output" in command else None
        self.raw = Path(command[raw_index + 1]) if raw_index is not None else None

    def write_lines(self, snapshots):
        self.output.write_text("\n".join(json.dumps(item) for item in snapshots) + "\n", encoding="utf-8")
        if self.raw:
            self.raw.write_bytes(b"fixture-frame")

    def poll(self):
        return 0


class ChallengeCaptureApiTests(unittest.TestCase):
    def test_hierarchy_capture_normalizes_parent_names_and_keeps_raw_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            analysis = root / "analysis"
            native = analysis / "native"
            native.mkdir(parents=True)
            (native / "kaipanla_guest_challenge.py").write_text("# test stub\n", encoding="utf-8")

            def fake_run(command, **_kwargs):
                response = Path(command[command.index("--output") + 1])
                response.parent.joinpath("kaipanla_plate_test.data").write_bytes(b"fixture-data")
                return SimpleNamespace(returncode=0, stdout="", stderr="")

            boards = [
                {"板块代码": "801001", "板块名称": "芯片"},
                {"板块代码": "800001", "板块名称": "科技"},
            ]
            with patch("kaipanla_plate.challenge.subprocess.run", side_effect=fake_run), patch(
                "kaipanla_plate.challenge._load_dataset_parser",
                return_value=lambda _blob: ("fixture", 1790000000, [
                    {"code": "801001", "name": "芯片", "parent_code": "800001"},
                ]),
            ):
                rows, data_day, metadata = fetch_socket_hierarchy(
                    analysis, root / "raw", boards, timeout=5,
                )
                self.assertTrue(Path(metadata["raw_file"]).is_file())

        self.assertEqual(data_day, "2026-09-21")
        self.assertEqual(rows[0]["父板块名称"], "科技")
        self.assertEqual(rows[1]["父板块代码"], "")
        self.assertEqual(metadata["resolved_rows"], 1)

    def test_stock_board_capture_parses_payload_and_reports_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            analysis = root / "analysis"
            native = analysis / "native"
            native.mkdir(parents=True)
            (native / "kaipanla_guest_challenge.py").write_text("# test stub\n", encoding="utf-8")
            payload = {"stock_id": "600000", "items": [{"plate_id": "801001"}], "max_size": 1}
            def fake_run(command, **_kwargs):
                output = Path(command[command.index("--output") + 1])
                output.write_bytes(b"stock-response")
                return SimpleNamespace(returncode=0, stdout="", stderr="")

            with patch("kaipanla_plate.challenge.subprocess.run", side_effect=fake_run), patch(
                "kaipanla_plate.challenge._load_driver_module",
                return_value=SimpleNamespace(
                    parse_stock_related_plate_response=lambda _blob: payload.copy()
                ),
            ):
                result, metadata = fetch_socket_stock_boards(
                    analysis, root / "raw", "600000", timeout=5,
                )
                self.assertTrue(Path(metadata["raw_file"]).is_file())

        self.assertEqual(result["items"][0]["plate_id"], "801001")
        self.assertEqual(metadata["item_count"], 1)
        self.assertTrue(metadata["is_full_snapshot"])

    def test_stock_detail_capture_returns_updates_and_command_coverage(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            analysis = root / "analysis"
            native = analysis / "native"
            native.mkdir(parents=True)
            (native / "kaipanla_guest_challenge.py").write_text("# test stub\n", encoding="utf-8")
            snapshot = {"stock_id": "600000", "command": 2005, "data": {"latest_raw": 100}}

            class Process(ImmediateProcess):
                def __init__(self, command, **kwargs):
                    super().__init__(command, **kwargs)
                    self.write_lines([snapshot])

            with patch("kaipanla_plate.challenge.subprocess.Popen", Process):
                updates, metadata = fetch_stock_detail(
                    analysis, root / "raw", "600000", duration=0, timeout=5,
                )
                self.assertTrue(Path(metadata["diagnostics_file"]).is_file())

        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0]["data"]["latest_raw"], 100)
        self.assertEqual(metadata["commands_received"], [2005])
        self.assertIn(2402, metadata["commands_missing"])

    def test_ladder_capture_verifies_pid_and_returns_first_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            analysis = root / "analysis"
            native = analysis / "native"
            native.mkdir(parents=True)
            (native / "kaipanla_guest_challenge.py").write_text("# test stub\n", encoding="utf-8")
            snapshot = {
                "command": 2120, "pid_type": 1, "order_type": 4,
                "items": [{"stock_id": "000001"}], "indexes": [],
            }

            class Process(ImmediateProcess):
                def __init__(self, command, **kwargs):
                    super().__init__(command, **kwargs)
                    self.write_lines([snapshot])

            with patch("kaipanla_plate.challenge.subprocess.Popen", Process):
                snapshots, metadata = fetch_limit_up_ladder(
                    analysis, root / "raw", command_id=2120, pid_type=1, duration=0,
                )
                self.assertTrue(Path(metadata["raw_file"]).is_file())

        self.assertEqual(snapshots[0]["items"][0]["stock_id"], "000001")
        self.assertEqual(metadata["snapshot_count"], 1)
        self.assertEqual(metadata["pid_type"], 1)


if __name__ == "__main__":
    unittest.main()
