"""Authenticated Delta Exchange India private orders WebSocket.

This module is deliberately observation-only: it authenticates, subscribes,
records order-channel messages, and exposes callbacks. It never places,
cancels, edits, or closes orders.

Delta protocol reference: https://docs.delta.exchange/ (Websocket Feed >
Authenticating > Current method; Private Channels > Orders).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional


LOGGER = logging.getLogger(__name__)


class PrivateOrderWebSocket:
    """Receive and persist private order events for one active product symbol.

    Args:
        api_key: Delta API key. Never logged or written to SQLite.
        api_secret: Delta API secret. Never logged or written to SQLite.
        symbol: Exact active option symbol, e.g. ``P-BTC-...``.
        db_path: Shared SQLite database path. The module creates its own tables.
        ws_url: Delta India production private WebSocket URL by default.
        on_order_event: Optional callback called after an order message is saved.
        on_health_change: Optional callback receiving a small health dictionary.
        reconnect_min_seconds/max_seconds: Exponential reconnect bounds.
    """

    def __init__(
        self,
        *,
        api_key: str,
        api_secret: str,
        symbol: str,
        db_path: str | Path,
        ws_url: str = "wss://socket.india.delta.exchange",
        on_order_event: Optional[Callable[[dict[str, Any]], None]] = None,
        on_health_change: Optional[Callable[[dict[str, Any]], None]] = None,
        reconnect_min_seconds: float = 2.0,
        reconnect_max_seconds: float = 30.0,
    ) -> None:
        if not api_key or not api_secret:
            raise ValueError("Delta API key and secret are required")
        if not symbol or symbol.strip() != symbol:
            raise ValueError("A non-empty exact product symbol is required")
        if reconnect_min_seconds <= 0 or reconnect_max_seconds < reconnect_min_seconds:
            raise ValueError("Invalid reconnect delay bounds")

        self._api_key = api_key
        self._api_secret = api_secret
        self.symbol = symbol
        self.db_path = Path(db_path)
        self.ws_url = ws_url
        self.on_order_event = on_order_event
        self.on_health_change = on_health_change
        self.reconnect_min_seconds = reconnect_min_seconds
        self.reconnect_max_seconds = reconnect_max_seconds

        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._ws_app: Any = None
        self._connection_id: Optional[str] = None
        self._authenticated = False
        self._subscribed = False
        self._snapshot_received = False
        self._db_lock = threading.Lock()
        self._initialize_database()
        prior_health = self.health_snapshot()
        # A persisted connection/sequence means this process is resuming an
        # existing stream. The next snapshot must be reconciled through REST.
        self._has_prior_session = bool(
            prior_health.get("connection_id") is not None
            or prior_health.get("last_seq_no") is not None
        )
        self._current_connection_needs_reconciliation = False

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).isoformat(timespec="milliseconds")

    @staticmethod
    def _signature(secret: str, message: str) -> str:
        return hmac.new(
            secret.encode("utf-8"), message.encode("utf-8"), hashlib.sha256
        ).hexdigest()

    @contextmanager
    def _connect_db(self):
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(str(self.db_path), timeout=10)
        connection.row_factory = sqlite3.Row
        try:
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def _initialize_database(self) -> None:
        with self._db_lock, self._connect_db() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                """CREATE TABLE IF NOT EXISTS private_order_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    order_id TEXT,
                    action TEXT,
                    reason TEXT,
                    state TEXT,
                    seq_no INTEGER,
                    is_snapshot INTEGER NOT NULL DEFAULT 0,
                    trigger_confirmed INTEGER NOT NULL DEFAULT 0,
                    event_timestamp_us INTEGER,
                    received_at_utc TEXT NOT NULL,
                    connection_id TEXT,
                    event_hash TEXT NOT NULL UNIQUE,
                    raw_json TEXT NOT NULL
                )"""
            )
            db.execute(
                """CREATE INDEX IF NOT EXISTS idx_private_order_events_order
                   ON private_order_events(symbol, order_id, id)"""
            )
            db.execute(
                """CREATE TABLE IF NOT EXISTS private_ws_health (
                    symbol TEXT PRIMARY KEY,
                    connection_id TEXT,
                    status TEXT NOT NULL,
                    authenticated INTEGER NOT NULL DEFAULT 0,
                    subscribed INTEGER NOT NULL DEFAULT 0,
                    snapshot_received INTEGER NOT NULL DEFAULT 0,
                    gap_detected INTEGER NOT NULL DEFAULT 0,
                    last_seq_no INTEGER,
                    last_message_utc TEXT,
                    last_error TEXT,
                    updated_at_utc TEXT NOT NULL
                )"""
            )
            health_columns = {
                row[1] for row in db.execute("PRAGMA table_info(private_ws_health)")
            }
            if "snapshot_received" not in health_columns:
                db.execute(
                    "ALTER TABLE private_ws_health ADD COLUMN snapshot_received INTEGER NOT NULL DEFAULT 0"
                )
            db.execute(
                """INSERT INTO private_ws_health
                   (symbol, status, updated_at_utc)
                   VALUES (?, 'stopped', ?)
                   ON CONFLICT(symbol) DO NOTHING""",
                (self.symbol, self._utc_now()),
            )

    def _update_health(self, **fields: Any) -> None:
        allowed = {
            "connection_id", "status", "authenticated", "subscribed",
            "snapshot_received", "gap_detected", "last_seq_no", "last_message_utc", "last_error",
        }
        updates = {key: value for key, value in fields.items() if key in allowed}
        if not updates:
            return
        updates["updated_at_utc"] = self._utc_now()
        assignments = ", ".join(f"{key} = ?" for key in updates)
        values = list(updates.values()) + [self.symbol]
        with self._db_lock, self._connect_db() as db:
            db.execute(
                f"UPDATE private_ws_health SET {assignments} WHERE symbol = ?",
                values,
            )
        self._notify_health()

    def _notify_health(self) -> None:
        if not self.on_health_change:
            return
        try:
            self.on_health_change(self.health_snapshot())
        except Exception:
            LOGGER.exception("Private WebSocket health callback failed")

    def health_snapshot(self) -> dict[str, Any]:
        with self._db_lock, self._connect_db() as db:
            row = db.execute(
                "SELECT * FROM private_ws_health WHERE symbol = ?", (self.symbol,)
            ).fetchone()
        return dict(row) if row else {"symbol": self.symbol, "status": "unknown"}

    def _send_authentication(self, ws: Any) -> None:
        timestamp = str(int(time.time()))
        signature = self._signature(self._api_secret, "GET" + timestamp + "/live")
        ws.send(json.dumps({
            "type": "key-auth",
            "payload": {
                "api-key": self._api_key,
                "signature": signature,
                "timestamp": int(timestamp),
            },
        }))

    def _send_subscription(self, ws: Any) -> None:
        ws.send(json.dumps({
            "type": "subscribe",
            "payload": {
                "channels": [{"name": "orders", "symbols": [self.symbol]}]
            },
        }))

    def on_open(self, ws: Any) -> None:
        self._connection_id = str(uuid.uuid4())
        self._authenticated = False
        self._subscribed = False
        self._snapshot_received = False
        self._current_connection_needs_reconciliation = self._has_prior_session
        self._has_prior_session = True
        self._update_health(
            connection_id=self._connection_id,
            status="connected_auth_pending",
            authenticated=0,
            subscribed=0,
            snapshot_received=0,
            last_error=None,
        )
        # Do not subscribe until Delta explicitly confirms key authentication.
        self._send_authentication(ws)

    def _invalidate_connection_state(self, reason: str) -> None:
        self._authenticated = False
        self._subscribed = False
        self._snapshot_received = False
        self._update_health(
            status="protocol_error",
            authenticated=0,
            subscribed=0,
            snapshot_received=0,
            last_error=reason,
        )

    def on_message(self, ws: Any, raw_message: str) -> None:
        try:
            message = json.loads(raw_message)
        except (TypeError, json.JSONDecodeError):
            self._invalidate_connection_state("Invalid JSON")
            LOGGER.warning("Ignoring non-JSON private WebSocket message")
            try:
                ws.close()
            except Exception:
                LOGGER.exception("Could not close socket after invalid JSON")
            return
        if not isinstance(message, dict):
            self._invalidate_connection_state("Unexpected JSON type")
            try:
                ws.close()
            except Exception:
                LOGGER.exception("Could not close socket after invalid JSON type")
            return

        message_type = message.get("type")
        if message_type == "key-auth":
            if message.get("success") is True:
                self._authenticated = True
                self._update_health(status="authenticated", authenticated=1, last_error=None)
                self._send_subscription(ws)
            else:
                # Authentication failures must not lead to a subscription attempt.
                status = str(message.get("status") or "authentication_failed")
                self._update_health(
                    status="authentication_failed",
                    authenticated=0,
                    subscribed=0,
                    last_error=status,
                )
                LOGGER.error("Delta private WebSocket authentication failed: %s", status)
                try:
                    ws.close()
                except Exception:
                    LOGGER.exception("Could not close socket after authentication failure")
            return

        if message_type == "subscriptions":
            if not self._authenticated:
                self._update_health(
                    status="protocol_error",
                    authenticated=0,
                    subscribed=0,
                    last_error="Subscription acknowledgement received before authentication",
                )
                return
            channels = message.get("channels") or []
            orders_ok = any(
                isinstance(channel, dict)
                and channel.get("name") == "orders"
                and not channel.get("error")
                and self.symbol in (channel.get("symbols") or [])
                for channel in channels
            )
            if orders_ok:
                self._subscribed = True
                self._update_health(status="subscribed", subscribed=1, last_error=None)
            else:
                self._update_health(
                    status="subscription_failed",
                    subscribed=0,
                    last_error="Orders subscription was not confirmed",
                )
                LOGGER.error("Delta did not confirm orders subscription for %s", self.symbol)
                try:
                    ws.close()
                except Exception:
                    LOGGER.exception("Could not close socket after subscription failure")
            return

        if message_type != "orders":
            return

        # An order payload is not trusted until both handshakes have completed.
        if not (self._authenticated and self._subscribed):
            LOGGER.warning("Ignoring orders message before authenticated subscription")
            return

        # Reject cross-symbol messages even if the server unexpectedly sends one.
        event_symbol = message.get("symbol")
        if event_symbol != self.symbol:
            LOGGER.warning("Ignoring order event for unexpected symbol %r", event_symbol)
            return

        self._persist_order_message(message)

    def _persist_order_message(self, message: dict[str, Any]) -> None:
        action = message.get("action")
        is_snapshot = action == "snapshot"
        seq_no = message.get("seq_no")
        if is_snapshot:
            seq_no = (message.get("meta") or {}).get("seq_no")

        order_id = message.get("order_id", message.get("id"))
        reason = message.get("reason")
        state = message.get("state")
        event_timestamp = message.get("timestamp")
        # A snapshot is context only. Only an incremental update carrying
        # stop_trigger can qualify as a Guardian trigger candidate.
        trigger_confirmed = bool(
            self._authenticated
            and self._subscribed
            and self._snapshot_received
            and not is_snapshot
            and action == "update"
            and reason == "stop_trigger"
            and order_id is not None
            and message.get("symbol") == self.symbol
        )

        canonical = json.dumps(message, sort_keys=True, separators=(",", ":"))
        event_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        received_at = self._utc_now()
        gap_detected = False

        with self._db_lock, self._connect_db() as db:
            health = db.execute(
                "SELECT last_seq_no, gap_detected FROM private_ws_health WHERE symbol = ?",
                (self.symbol,),
            ).fetchone()
            previous_seq = health["last_seq_no"] if health else None
            old_gap = int(health["gap_detected"] or 0) if health else 0

            existing = db.execute(
                "SELECT 1 FROM private_order_events WHERE event_hash = ?",
                (event_hash,),
            ).fetchone()
            duplicate_event = existing is not None
            if duplicate_event and not is_snapshot:
                # Exact duplicate incremental delivery is harmless and must not
                # call Guardian twice. A duplicate snapshot still establishes
                # readiness for this new connection and must be processed below.
                return

            if is_snapshot:
                if self._current_connection_needs_reconciliation or not isinstance(seq_no, int):
                    # Even a complete reconnect snapshot cannot prove that a
                    # stop-trigger/fill event was not missed while disconnected.
                    gap_detected = True
                self._current_connection_needs_reconciliation = False
                self._snapshot_received = True
            elif previous_seq is not None:
                if not isinstance(seq_no, int) or seq_no != int(previous_seq) + 1:
                    gap_detected = True
            else:
                # An incremental update without a sequence baseline is unsafe.
                gap_detected = True

            if old_gap or gap_detected:
                # A trigger candidate is not actionable while any event gap is latched.
                trigger_confirmed = False

            db.execute(
                """INSERT OR IGNORE INTO private_order_events
                   (symbol, order_id, action, reason, state, seq_no, is_snapshot,
                    trigger_confirmed, event_timestamp_us, received_at_utc,
                    connection_id, event_hash, raw_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    self.symbol,
                    str(order_id) if order_id is not None else None,
                    action,
                    reason,
                    state,
                    int(seq_no) if isinstance(seq_no, int) else None,
                    int(is_snapshot),
                    int(trigger_confirmed),
                    int(event_timestamp) if isinstance(event_timestamp, int) else None,
                    received_at,
                    self._connection_id,
                    event_hash,
                    canonical,
                ),
            )

            new_last_seq = previous_seq
            if isinstance(seq_no, int):
                if is_snapshot:
                    # Snapshot sequence is a baseline for a new subscription;
                    # it never clears an already-detected gap requiring REST reconciliation.
                    new_last_seq = max(int(previous_seq or 0), seq_no)
                elif previous_seq is None or seq_no > int(previous_seq):
                    new_last_seq = seq_no

            db.execute(
                """UPDATE private_ws_health
                   SET last_seq_no = ?,
                       gap_detected = ?,
                       last_message_utc = ?,
                       updated_at_utc = ?
                   WHERE symbol = ?""",
                (
                    new_last_seq,
                    int(bool(old_gap or gap_detected)),
                    received_at,
                    received_at,
                    self.symbol,
                ),
            )

        if is_snapshot:
            self._update_health(snapshot_received=1)

        if gap_detected:
            LOGGER.error(
                "Private order event sequence gap for %s; REST reconciliation is required",
                self.symbol,
            )
        event = {
            "symbol": self.symbol,
            "order_id": str(order_id) if order_id is not None else None,
            "action": action,
            "reason": reason,
            "state": state,
            "seq_no": seq_no,
            "is_snapshot": is_snapshot,
            "trigger_confirmed": trigger_confirmed,
            "sequence_gap_detected": gap_detected,
            "raw": message,
        }
        if self.on_order_event and not duplicate_event:
            try:
                self.on_order_event(event)
            except Exception:
                LOGGER.exception("Private WebSocket order callback failed")

    def on_error(self, ws: Any, error: Any) -> None:
        # Avoid logging request headers or credential material.
        safe_error = str(error)[:500]
        self._authenticated = False
        self._subscribed = False
        self._snapshot_received = False
        self._update_health(
            status="socket_error",
            last_error=safe_error,
            authenticated=0,
            subscribed=0,
            snapshot_received=0,
        )
        LOGGER.error("Delta private WebSocket error: %s", safe_error)

    def on_close(self, ws: Any, status_code: Any, message: Any) -> None:
        self._authenticated = False
        self._subscribed = False
        self._snapshot_received = False
        self._update_health(
            status="disconnected",
            authenticated=0,
            subscribed=0,
            snapshot_received=0,
            last_error=(str(message)[:500] if message else None),
        )
        LOGGER.warning("Delta private WebSocket closed (code=%s)", status_code)

    def start(self) -> None:
        """Start the reconnecting socket loop in a daemon thread."""
        if self._thread and self._thread.is_alive():
            raise RuntimeError("Private order WebSocket is already running")
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name=f"delta-private-orders-{self.symbol}",
            daemon=True,
        )
        self._thread.start()

    def _run_loop(self) -> None:
        try:
            import websocket  # websocket-client package
        except ImportError:
            self._update_health(
                status="dependency_missing",
                last_error="Install websocket-client in the project virtualenv",
            )
            LOGGER.exception("websocket-client is not installed")
            return

        delay = self.reconnect_min_seconds
        while not self._stop_event.is_set():
            self._update_health(
                status="connecting", authenticated=0, subscribed=0, snapshot_received=0
            )
            self._ws_app = websocket.WebSocketApp(
                self.ws_url,
                on_open=self.on_open,
                on_message=self.on_message,
                on_error=self.on_error,
                on_close=self.on_close,
            )
            try:
                self._ws_app.run_forever(ping_interval=30, ping_timeout=10)
            except Exception as exc:
                self.on_error(self._ws_app, exc)
            self._ws_app = None
            if self._stop_event.is_set():
                break
            self._stop_event.wait(delay)
            delay = min(delay * 2, self.reconnect_max_seconds)

    def stop(self, join_timeout: float = 5.0) -> None:
        """Stop the socket loop without sending any exchange order action."""
        self._stop_event.set()
        ws = self._ws_app
        if ws is not None:
            try:
                ws.close()
            except Exception:
                LOGGER.exception("Error while closing private WebSocket")
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=join_timeout)
        still_alive = bool(self._thread and self._thread.is_alive())
        self._authenticated = False
        self._subscribed = False
        self._snapshot_received = False
        self._update_health(
            status="stop_timeout" if still_alive else "stopped",
            authenticated=0,
            subscribed=0,
            snapshot_received=0,
            last_error="WebSocket thread did not stop before timeout" if still_alive else None,
        )

    def is_ready(self) -> bool:
        """True only after this instance and persisted health confirm both handshakes."""
        health = self.health_snapshot()
        return bool(
            self._authenticated
            and self._subscribed
            and self._snapshot_received
            and health.get("authenticated")
            and health.get("subscribed")
            and health.get("snapshot_received")
        )

    def sequence_watermark(self) -> Optional[int]:
        """Return the latest persisted per-symbol order sequence number."""
        value = self.health_snapshot().get("last_seq_no")
        return int(value) if value is not None else None

    def confirm_rest_reconciliation(self, reconciled_through_seq_no: int) -> None:
        """Clear a latched gap only if REST reconciliation used a stable WS watermark.

        The caller should capture a watermark, fetch positions/open orders/order
        history through REST, capture the watermark again, and retry reconciliation
        if it changed. This method then verifies that no newer WS event arrived.
        """
        if not isinstance(reconciled_through_seq_no, int):
            raise ValueError("A valid integer sequence watermark is required")
        if not self.is_ready():
            raise RuntimeError("Cannot clear sequence gap while private WebSocket is not ready")
        with self._db_lock, self._connect_db() as db:
            row = db.execute(
                "SELECT last_seq_no FROM private_ws_health WHERE symbol = ?",
                (self.symbol,),
            ).fetchone()
            current = row["last_seq_no"] if row else None
            if current != reconciled_through_seq_no:
                raise RuntimeError(
                    "Order stream advanced during REST reconciliation; reconcile again"
                )
            db.execute(
                "UPDATE private_ws_health SET gap_detected = 0, updated_at_utc = ? "
                "WHERE symbol = ?",
                (self._utc_now(), self.symbol),
            )
        self._notify_health()

    def has_sequence_gap(self) -> bool:
        """A sequence gap remains latched until external REST reconciliation."""
        return bool(self.health_snapshot().get("gap_detected"))
