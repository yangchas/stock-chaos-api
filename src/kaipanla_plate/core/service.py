"""Run configured Kaipanla Socket feeds and emit versioned messages.

The service owns upstream connections only. It does not persist snapshots or
serve HTTP; a caller consumes :meth:`get_event` and chooses an adapter.
"""

from __future__ import annotations

from collections import deque
from pathlib import Path
from queue import Empty, Full, Queue
import random
import tempfile
import threading
import time
from typing import Any, Callable

from .contracts import FeedMessage, FeedMessageKind, FeedType, SubscriptionPlan, SubscriptionSpec


class FeedBackpressureError(RuntimeError):
    """Raised when an event consumer cannot keep up with upstream updates."""


class SubscriptionService:
    """Maintain a fixed set of upstream feeds in one process.

    Each unique spec owns one worker and one upstream subscription session.
    Socket sessions are periodically renewed; the protocol driver handles
    reconnects inside each session. Events are placed on a bounded queue. If
    the consumer remains behind, the service stops rather than silently losing
    deltas and publishing a corrupt current state.
    """

    def __init__(
        self,
        plan: SubscriptionPlan,
        *,
        analysis_dir: Path | None = None,
        session_duration_seconds: float = 21_600,
        timeout_seconds: float = 30,
        queue_capacity: int = 8_192,
        queue_full_timeout_seconds: float = 5,
        reconnect_max_seconds: float = 30,
    ) -> None:
        if session_duration_seconds <= 0:
            raise ValueError("session_duration_seconds must be positive")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if queue_capacity < 1 or queue_full_timeout_seconds <= 0:
            raise ValueError("queue capacity and full timeout must be positive")
        if reconnect_max_seconds < 1:
            raise ValueError("reconnect_max_seconds must be at least one second")

        self.plan = plan
        self.analysis_dir = Path(analysis_dir).resolve() if analysis_dir else None
        self.session_duration_seconds = float(session_duration_seconds)
        self.timeout_seconds = float(timeout_seconds)
        self.queue_full_timeout_seconds = float(queue_full_timeout_seconds)
        self.reconnect_max_seconds = float(reconnect_max_seconds)
        self._events: Queue[FeedMessage] = Queue(maxsize=queue_capacity)
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._started = False
        self._sequence: dict[str, int] = {spec.feed_id: 0 for spec in plan.subscriptions}
        self._sequence_lock = threading.Lock()
        self._pending: deque[FeedMessage] = deque()
        self._pending_lock = threading.Lock()
        self._fatal_error: str = ""

    @property
    def specs(self) -> tuple[SubscriptionSpec, ...]:
        return self.plan.subscriptions

    @property
    def stop_requested(self) -> bool:
        return self._stop.is_set()

    @property
    def is_drained(self) -> bool:
        return (
            self._stop.is_set()
            and all(not thread.is_alive() for thread in self._threads)
            and self._events.empty()
            and not self._has_pending()
        )

    def start(self) -> None:
        if self._started:
            raise RuntimeError("subscription service can only be started once")
        self._started = True
        self._threads = [
            threading.Thread(
                target=self._run_feed,
                args=(spec, index),
                name=f"kaipanla-{spec.feed_type.value}-{index}",
                daemon=True,
            )
            for index, spec in enumerate(self.plan.subscriptions)
        ]
        for thread in self._threads:
            thread.start()

    def stop(self, join_timeout_seconds: float = 10) -> None:
        self._stop.set()
        deadline = time.monotonic() + max(0, join_timeout_seconds)
        for thread in self._threads:
            thread.join(timeout=max(0, deadline - time.monotonic()))

    def get_event(self, timeout: float | None = None) -> FeedMessage | None:
        """Return one message, or ``None`` on timeout/after all workers drain."""
        try:
            return self._events.get(timeout=timeout)
        except Empty:
            with self._pending_lock:
                if self._pending:
                    return self._pending.popleft()
            return None

    def iter_events(self, poll_seconds: float = 0.5):
        while True:
            event = self.get_event(timeout=poll_seconds)
            if event is not None:
                yield event
            elif self.is_drained:
                return

    def _has_pending(self) -> bool:
        with self._pending_lock:
            return bool(self._pending)

    def _next_sequence(self, feed_id: str) -> int:
        with self._sequence_lock:
            self._sequence[feed_id] += 1
            return self._sequence[feed_id]

    def _enqueue(self, message: FeedMessage) -> bool:
        deadline = time.monotonic() + self.queue_full_timeout_seconds
        while True:
            try:
                self._events.put(message, timeout=0.1)
                return True
            except Full:
                if time.monotonic() >= deadline:
                    error = (
                        f"feed event queue stayed full for {self.queue_full_timeout_seconds:g}s; "
                        "subscription service stopped to avoid losing updates"
                    )
                    self._fatal_error = error
                    self._stop.set()
                    terminal = FeedMessage.create(
                        feed_id=message.feed_id,
                        feed_type=message.feed_type,
                        kind=FeedMessageKind.STATUS,
                        sequence=self._next_sequence(message.feed_id),
                        state="failed",
                        error=error,
                    )
                    with self._pending_lock:
                        self._pending.append(terminal)
                    return False

    def _emit_status(self, spec: SubscriptionSpec, state: str, error: str = "") -> None:
        message = FeedMessage.create(
            feed_id=spec.feed_id,
            feed_type=spec.feed_type,
            kind=FeedMessageKind.STATUS,
            sequence=self._next_sequence(spec.feed_id),
            state=state,
            error=error,
        )
        self._enqueue(message)

    def _emit_source_update(
        self,
        spec: SubscriptionSpec,
        payload: dict[str, Any],
        previous_sequence: list[int],
    ) -> None:
        if spec.feed_type is FeedType.STOCK_DETAIL:
            kind = FeedMessageKind.UPDATE
        else:
            indexes = payload.get("indexes") or []
            items = payload.get("items") or []
            is_full = not indexes
            if spec.feed_type is FeedType.REALTIME_STOCKS:
                requested = int(payload.get("count") or spec.params["count"])
                is_full = is_full or len(indexes) == requested
            kind = FeedMessageKind.SNAPSHOT if is_full else FeedMessageKind.DELTA

        if kind is FeedMessageKind.DELTA and previous_sequence[0] == 0:
            raise RuntimeError("received a list delta before the first full snapshot; reconnecting for resync")

        sequence = self._next_sequence(spec.feed_id)
        message = FeedMessage.create(
            feed_id=spec.feed_id,
            feed_type=spec.feed_type,
            kind=kind,
            sequence=sequence,
            base_sequence=previous_sequence[0] if kind is FeedMessageKind.DELTA else None,
            payload=payload,
            source_time=(
                payload.get("timestamp")
                or payload.get("received_at")
                or payload.get("date")
                or payload.get("day")
                or ""
            ),
            connection_generation=payload.get("connection_generation", 0),
        )
        if self._enqueue(message):
            previous_sequence[0] = sequence
        else:
            raise FeedBackpressureError(self._fatal_error or "feed event queue is closed")

    def _run_feed(self, spec: SubscriptionSpec, order: int) -> None:
        if self._stop.wait(self.plan.startup_stagger_seconds * order):
            return
        failures = 0
        live_generation = 0
        self._emit_status(spec, "connecting")

        while not self._stop.is_set():
            previous_sequence = [0]
            live_generation = 0

            def on_update(payload: dict[str, Any]) -> None:
                nonlocal live_generation
                generation = int(payload.get("connection_generation", 0) or 0)
                if generation != live_generation:
                    live_generation = generation
                    self._emit_status(spec, "live")
                self._emit_source_update(spec, payload, previous_sequence)

            try:
                with tempfile.TemporaryDirectory(prefix="kaipanla-feed-") as raw_tmp:
                    self._capture_session(spec, Path(raw_tmp), on_update)
                failures = 0
                if not self._stop.is_set():
                    self._emit_status(spec, "reconnecting", "socket session window ended")
                    self._stop.wait(0.25)
            except InterruptedError:
                if not self._stop.is_set():
                    self._emit_status(spec, "stale", "subscription was interrupted")
            except FeedBackpressureError:
                return
            except Exception as exc:
                if self._stop.is_set():
                    break
                failures += 1
                self._emit_status(spec, "stale", str(exc))
                delay_cap = min(self.reconnect_max_seconds, float(2 ** min(failures - 1, 10)))
                delay = random.uniform(delay_cap * 0.8, delay_cap)
                self._emit_status(spec, "reconnecting", f"retry in {delay:.1f}s")
                self._stop.wait(delay)

        if self._fatal_error:
            return
        self._emit_status(spec, "stopped")

    def _capture_session(
        self,
        spec: SubscriptionSpec,
        raw_dir: Path,
        on_update: Callable[[dict[str, Any]], None],
    ) -> None:
        # Import the protocol adapter lazily: importing the contracts alone does
        # not initialize the APK runtime or its native dependencies.
        from ..challenge import (
            fetch_auction_bidding,
            fetch_limit_up_ladder,
            fetch_realtime_stock_quotes,
            fetch_stock_detail,
        )

        params = dict(spec.params)
        common = {
            "analysis_dir": self.analysis_dir,
            "raw_dir": raw_dir,
            "duration": self.session_duration_seconds,
            "timeout": self.timeout_seconds,
            "stop_event": self._stop,
        }
        if spec.feed_type is FeedType.REALTIME_STOCKS:
            fetch_realtime_stock_quotes(
                **common,
                **params,
                on_snapshot=on_update,
                collect_snapshots=False,
            )
        elif spec.feed_type is FeedType.AUCTION:
            fetch_auction_bidding(
                **common,
                **params,
                on_snapshot=on_update,
                collect_snapshots=False,
            )
        elif spec.feed_type is FeedType.LIMIT_UP_LADDER:
            fetch_limit_up_ladder(
                **common,
                **params,
                on_snapshot=on_update,
                collect_snapshots=False,
            )
        elif spec.feed_type is FeedType.STOCK_DETAIL:
            fetch_stock_detail(
                **common,
                stock_id=params["stock_id"],
                kline_period=params["kline_period"],
                kline_count=params["kline_count"],
                on_update=on_update,
                collect_updates=False,
            )
        else:  # pragma: no cover - guarded by FeedType validation
            raise ValueError(f"unsupported feed type: {spec.feed_type}")
