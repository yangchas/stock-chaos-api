"""Persist subscription messages for read-only consumers.

This module is an upper-layer adapter. The pip package emits FeedMessage
objects and has no dependency on this publisher.
"""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import re
import time
from typing import Any
from uuid import uuid4

from kaipanla_plate.core import FeedMessage, FeedMessageKind, FeedType, SubscriptionService


class _SingleWriterLock:
    """OS-released lock preventing two collectors from writing one output root."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.stream = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.stream = self.path.open("a+b")
        self.stream.seek(0, os.SEEK_END)
        if self.stream.tell() == 0:
            self.stream.write(b"\0")
            self.stream.flush()
        self.stream.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self.stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (OSError, ImportError) as exc:
            self.stream.close()
            self.stream = None
            raise RuntimeError(f"another publisher owns {self.path.parent}") from exc

    def release(self) -> None:
        if self.stream is None:
            return
        try:
            self.stream.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self.stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.stream.fileno(), fcntl.LOCK_UN)
        finally:
            self.stream.close()
            self.stream = None


class FilePublisher:
    """Write atomic current snapshots and append-only session event files."""

    def __init__(self, output_dir: Path, service: SubscriptionService) -> None:
        self.output_dir = Path(output_dir).resolve()
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self._writer_lock = _SingleWriterLock(self.output_dir / ".publisher.lock")
        self._writer_lock.acquire()
        try:
            self.current_dir = self.output_dir / "current"
            self.events_dir = self.output_dir / "events"
            self.session_id = datetime.now().astimezone().strftime("%Y%m%d_%H%M%S") + "_" + uuid4().hex[:8]
            self.current_dir.mkdir(parents=True, exist_ok=True)
            self.events_dir.mkdir(parents=True, exist_ok=True)
            self.service = service
            self.states: dict[str, dict[str, Any]] = {
                spec.feed_id: {
                    "spec": spec,
                    "status": "starting",
                    "data_status": "awaiting_snapshot",
                    "error": "",
                    "sequence": 0,
                    "data_sequence": 0,
                    "received_at": "",
                    "status_updated_at": "",
                    "source_time": "",
                    "index_names": [],
                    "days": [],
                    "server_total": 0,
                    "slots": {},
                    "commands": {},
                    "last_event_kind": "",
                }
                for spec in service.specs
            }
            self.dirty: set[str] = set(self.states)
            self.event_streams: dict[str, Any] = {}
            self.manifest_sequence = 0
        except BaseException:
            self._writer_lock.release()
            raise

    def consume(self, *, flush_interval_seconds: float = 0.5) -> None:
        if flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        last_flush = time.monotonic()
        while not self.service.is_drained:
            event = self.service.get_event(timeout=min(0.2, flush_interval_seconds))
            if event is not None:
                self._apply(event)
            if self.dirty and time.monotonic() - last_flush >= flush_interval_seconds:
                self.flush()
                last_flush = time.monotonic()
        self.flush()

    def close(self) -> None:
        try:
            for state in self.states.values():
                if state["status"] not in ("failed", "stopped"):
                    state["status"] = "stopped"
                    state["data_status"] = "stale"
                    self.dirty.add(state["spec"].feed_id)
            try:
                self.flush()
            finally:
                for stream in self.event_streams.values():
                    try:
                        stream.flush()
                        stream.close()
                    except OSError:
                        pass
                self.event_streams.clear()
        finally:
            self._writer_lock.release()

    def _event_path(self, feed_id: str, received_at: str) -> Path:
        # feed_id is generated from a validated enum and a fixed-length digest.
        if not re.fullmatch(r"[a-z0-9_-]{1,64}", feed_id):
            raise ValueError("invalid feed_id in core event")
        try:
            day = datetime.fromisoformat(received_at).astimezone().strftime("%Y-%m-%d")
        except ValueError:
            day = datetime.now().astimezone().strftime("%Y-%m-%d")
        path = self.events_dir / day / self.session_id / f"{feed_id}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def _append_event(self, event: FeedMessage) -> None:
        stream = self.event_streams.get(event.feed_id)
        if stream is None:
            stream = self._event_path(event.feed_id, event.received_at).open(
                "a", encoding="utf-8", newline="\n"
            )
            self.event_streams[event.feed_id] = stream
        stream.write(
            json.dumps(event.to_dict(), ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            + "\n"
        )

    def _apply(self, event: FeedMessage) -> None:
        state = self.states.get(event.feed_id)
        if state is None:
            raise ValueError(f"received an event for unconfigured feed {event.feed_id}")
        self._append_event(event)
        state["sequence"] = event.sequence
        state["status_updated_at"] = event.received_at
        state["last_event_kind"] = event.kind.value

        if event.kind is FeedMessageKind.STATUS:
            state["status"] = event.state or "unknown"
            state["error"] = event.error
            if event.state in ("reconnecting", "stale", "stopped", "failed"):
                state["data_status"] = "stale"
        elif event.feed_type is FeedType.STOCK_DETAIL:
            state["received_at"] = event.received_at
            state["source_time"] = event.source_time
            state["data_sequence"] = event.sequence
            command = str(event.payload.get("command", "unknown"))
            state["commands"][command] = dict(event.payload)
            state["status"] = "live"
            state["data_status"] = "current"
            state["error"] = ""
        else:
            state["received_at"] = event.received_at
            state["source_time"] = event.source_time
            if isinstance(event.payload.get("index_names"), list):
                state["index_names"] = event.payload["index_names"]
            if isinstance(event.payload.get("days"), list):
                state["days"] = event.payload["days"]
            total = event.payload.get("total")
            if total is None:
                total = event.payload.get("max_size")
            if total is not None:
                try:
                    state["server_total"] = int(total)
                except (TypeError, ValueError, OverflowError):
                    state["data_status"] = "stale"
                    state["error"] = "feed payload total is not an integer"
                    self.dirty.add(event.feed_id)
                    return
            expected_base = state["data_sequence"]
            if event.kind is FeedMessageKind.DELTA and (
                state["data_status"] != "current" or event.base_sequence != expected_base
            ):
                state["data_status"] = "stale"
                state["error"] = (
                    f"delta base sequence {event.base_sequence} does not match a current "
                    f"data sequence {expected_base}; awaiting a full snapshot"
                )
            elif self._apply_list_update(state, event):
                state["status"] = "live"
                state["data_status"] = "current"
                state["data_sequence"] = event.sequence
                state["error"] = ""
            else:
                state["data_status"] = "stale"
        self.dirty.add(event.feed_id)

    @staticmethod
    def _apply_list_update(state: dict[str, Any], event: FeedMessage) -> bool:
        payload = event.payload
        items = payload.get("items", [])
        if not isinstance(items, list):
            state["error"] = "feed payload items is not a list"
            return False
        if any(not isinstance(item, dict) for item in items):
            state["error"] = "feed payload contains a non-object row"
            return False

        indexes = payload.get("indexes", [])
        if indexes is None:
            indexes = []
        if not isinstance(indexes, list):
            state["error"] = "feed payload indexes is not a list"
            return False

        spec = state["spec"]
        params = spec.params
        if event.kind is FeedMessageKind.SNAPSHOT:
            if indexes and len(indexes) != len(items):
                state["error"] = "snapshot indexes count does not match items count"
                return False
            if indexes:
                raw_positions = indexes
            else:
                raw_start = payload.get("start", payload.get("index", params.get("start", 0)))
                try:
                    if isinstance(raw_start, bool):
                        raise ValueError
                    if isinstance(raw_start, float) and not raw_start.is_integer():
                        raise ValueError
                    start = int(raw_start)
                    if start < 0:
                        raise ValueError
                except (TypeError, ValueError, OverflowError):
                    state["error"] = "snapshot start index is invalid"
                    return False
                raw_positions = list(range(start, start + len(items)))
        else:
            if len(indexes) != len(items):
                state["error"] = (
                    f"delta sequence {event.sequence} has {len(indexes)} indexes for {len(items)} items; "
                    "a new full snapshot is required"
                )
                return False
            raw_positions = indexes

        positions: list[int] = []
        try:
            for value in raw_positions:
                if isinstance(value, bool):
                    raise ValueError
                if isinstance(value, float) and (not value.is_integer()):
                    raise ValueError
                position = int(value)
                if position < 0:
                    raise ValueError
                positions.append(position)
        except (TypeError, ValueError, OverflowError):
            state["error"] = "feed payload contains an invalid row index"
            return False
        if len(set(positions)) != len(positions):
            state["error"] = "feed payload contains duplicate row indexes"
            return False

        if event.kind is FeedMessageKind.SNAPSHOT:
            state["slots"].clear()

        for position, item in zip(positions, items):
            code = str(item.get("stock_id", "")).strip()
            if not code:
                continue
            # A stock can occupy only one current rank in a view.
            for old_position, old_item in list(state["slots"].items()):
                if old_position != position and str(old_item.get("stock_id", "")).strip() == code:
                    del state["slots"][old_position]
            state["slots"][position] = item
        return True

    def _current_payload(self, feed_id: str, state: dict[str, Any]) -> dict[str, Any]:
        spec = state["spec"]
        payload: dict[str, Any] = {
            "schema_version": "1.0",
            "feed_id": feed_id,
            "feed_type": spec.feed_type.value,
            "name": spec.name or feed_id,
            "params": dict(spec.params),
            "sequence": state["sequence"],
            "data_sequence": state["data_sequence"],
            "status": state["status"],
            "data_status": state["data_status"],
            "error": state["error"],
            "received_at": state["received_at"],
            "status_updated_at": state["status_updated_at"],
            "source_time": state["source_time"],
            "last_event_kind": state["last_event_kind"],
        }
        if spec.feed_type is FeedType.STOCK_DETAIL:
            payload["commands"] = state["commands"]
        else:
            payload["index_names"] = state["index_names"]
            payload["days"] = state["days"]
            payload["server_total"] = state["server_total"]
            payload["rows"] = [
                {"rank": position + 1, "item": item}
                for position, item in sorted(state["slots"].items())
            ]
        return payload

    def flush(self) -> None:
        if not self.dirty:
            return
        for feed_id in tuple(self.dirty):
            state = self.states[feed_id]
            path = self.current_dir / f"{feed_id}.json"
            self._atomic_json(path, self._current_payload(feed_id, state))
        self.dirty.clear()

        self.manifest_sequence += 1
        manifest = {
            "schema_version": "1.0",
            "publisher_session_id": self.session_id,
            "generation": self.manifest_sequence,
            "generated_at": datetime.now().astimezone().isoformat(timespec="milliseconds"),
            "feeds": {
                feed_id: {
                    "file": f"{feed_id}.json",
                    "feed_type": state["spec"].feed_type.value,
                    "name": state["spec"].name or feed_id,
                    "params": dict(state["spec"].params),
                    "status": state["status"],
                    "data_status": state["data_status"],
                    "sequence": state["sequence"],
                    "received_at": state["received_at"],
                    "error": state["error"],
                }
                for feed_id, state in self.states.items()
            },
        }
        self._atomic_json(self.current_dir / "manifest.json", manifest)
        for stream in self.event_streams.values():
            stream.flush()

    @staticmethod
    def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        with temporary.open("w", encoding="utf-8", newline="\n") as stream:
            json.dump(payload, stream, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
