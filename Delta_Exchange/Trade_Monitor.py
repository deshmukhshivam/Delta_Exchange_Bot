# """
# Trade Monitor — Delta Exchange India
# READ-ONLY monitor for one saved trade.

# No order placement, cancellation, or trade-file modification.
# Replace get_active_trade_context() later to connect a strategy/provider.
# The symbol and product_id returned for this trade remain locked for its lifetime.
# """

# import json
# import os
# import sys
# import threading
# import time
# from datetime import datetime
# from pathlib import Path
# from zoneinfo import ZoneInfo

# import websocket

# # ============================================================
# # PROJECT PATHS AND IMPORTS
# # ============================================================

# MODULE_DIR = Path(__file__).resolve().parent
# PROJECT_DIR = MODULE_DIR.parent
# DATA_DIR = PROJECT_DIR / "data"

# os.chdir(MODULE_DIR)
# if str(MODULE_DIR) not in sys.path:
#     sys.path.insert(0, str(MODULE_DIR))

# from client import DeltaClient


# # ============================================================
# # CONFIGURATION — EDIT THESE VALUES WHEN REQUIRED
# # ============================================================

# TRADE_FILE = DATA_DIR / "test_trade.json"
# WEBSOCKET_URL = "wss://public-socket.india.delta.exchange"

# REST_POLL_SECONDS = 2
# RECONNECT_SECONDS = 5
# WEBSOCKET_PING_INTERVAL = 20
# WEBSOCKET_PING_TIMEOUT = 10

# IST = ZoneInfo("Asia/Kolkata")


# # ============================================================
# # SYMBOL / TRADE SOURCE ADAPTER
# # ============================================================

# def get_active_trade_context():
#     """
#     Current source: data/test_trade.json

#     FUTURE INTEGRATION:
#     Replace only this function with a strategy/Trade_Manager provider.

#     Required fields:
#         symbol, product_id, entry_order_id,
#         stop_loss_order_id, target_order_id

#     Optional:
#         entry_price, filled_quantity, status

#     The returned symbol is locked for this opened trade. Do not
#     follow the strategy's next selected symbol while monitoring it.
#     """

#     if not TRADE_FILE.exists():
#         raise FileNotFoundError(f"Trade record not found: {TRADE_FILE}")

#     with TRADE_FILE.open("r", encoding="utf-8") as file:
#         saved = json.load(file)

#     context = {
#         "symbol": saved.get("symbol") or saved.get("product_symbol"),
#         "product_id": saved.get("product_id"),
#         "entry_order_id": saved.get("entry_order_id"),
#         "stop_loss_order_id": saved.get("stop_loss_order_id"),
#         "target_order_id": saved.get("target_order_id"),
#         "entry_price": saved.get("entry_price"),
#         "filled_quantity": saved.get("filled_quantity"),
#         "saved_status": saved.get("status"),
#     }

#     required = (
#         "symbol",
#         "product_id",
#         "entry_order_id",
#         "stop_loss_order_id",
#         "target_order_id",
#     )
#     missing = [
#         field for field in required
#         if context.get(field) in (None, "")
#     ]
#     if missing:
#         raise ValueError(
#             "Trade record is missing required fields: "
#             + ", ".join(missing)
#         )

#     context["symbol"] = str(context["symbol"])
#     context["product_id"] = int(context["product_id"])
#     context["entry_order_id"] = int(context["entry_order_id"])
#     context["stop_loss_order_id"] = int(context["stop_loss_order_id"])
#     context["target_order_id"] = int(context["target_order_id"])

#     return context


# # ============================================================
# # DELTA REST API — READ-ONLY
# # ============================================================

# client = DeltaClient()


# def authenticated_get(path, params=None):
#     response = client.request(
#         method="GET",
#         path=path,
#         params=params,
#         authenticated=True,
#     )
#     if not isinstance(response, dict) or not response.get("success"):
#         raise RuntimeError(f"Delta API GET failed for {path}: {response}")
#     return response.get("result")


# def get_order(order_id):
#     result = authenticated_get(f"/v2/orders/{int(order_id)}")
#     if not isinstance(result, dict):
#         raise RuntimeError(
#             f"Unexpected order response for order {order_id}: {result}"
#         )
#     return result


# def get_position(product_id):
#     result = authenticated_get(
#         "/v2/positions",
#         params={"product_id": int(product_id)},
#     )

#     if isinstance(result, list):
#         matching = [
#             item for item in result
#             if int(item.get("product_id") or 0) == int(product_id)
#         ]
#         return matching[0] if matching else {}

#     if isinstance(result, dict):
#         return result

#     return {}


# # ============================================================
# # DISPLAY HELPERS
# # ============================================================

# def now_ist():
#     return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")


# def print_order_line(label, order_id, order):
#     state = str(order.get("state", "UNKNOWN")).lower()
#     side = order.get("side", "-")
#     size = order.get("size", "-")
#     unfilled = order.get("unfilled_size", "-")

#     extra = ""
#     if order.get("stop_price") is not None:
#         extra = (
#             f" | Trigger={order.get('stop_price')}"
#             f" | Limit={order.get('limit_price')}"
#         )

#     print(
#         f"{label:<10} ID={order_id} | State={state:<10} "
#         f"| Side={side} | Size={size} | Unfilled={unfilled}{extra}"
#     )


# # ============================================================
# # OPTION WEBSOCKET FEED
# # ============================================================

# class OptionPriceFeed:
#     """
#     Uses the option channels already used by Put_Buy.py:
#     ob_l1 = best bid/ask; trades = last traded price.
#     """

#     def __init__(self, symbol):
#         self.symbol = symbol
#         self.lock = threading.Lock()
#         self.bid = None
#         self.ask = None
#         self.last_price = None
#         self.last_update = None
#         self.ws = None
#         self.thread = None
#         self.stop_event = threading.Event()

#     def on_open(self, ws):
#         self.ws = ws
#         message = {
#             "type": "subscribe",
#             "payload": {
#                 "channels": [
#                     {"name": "ob_l1", "symbols": [self.symbol]},
#                     {"name": "trades", "symbols": [self.symbol]},
#                 ]
#             },
#         }
#         ws.send(json.dumps(message))
#         print(f"[WS CONNECTED] Subscribed to option: {self.symbol}")

#     def on_message(self, ws, message):
#         try:
#             data = json.loads(message)
#             if data.get("sy") != self.symbol:
#                 return

#             message_type = data.get("type")

#             with self.lock:
#                 if message_type == "ob_l1":
#                     raw_bid = data.get("bp")
#                     raw_ask = data.get("ap")

#                     if raw_bid is not None:
#                         bid = float(raw_bid)
#                         if bid > 0:
#                             self.bid = bid

#                     if raw_ask is not None:
#                         ask = float(raw_ask)
#                         if ask > 0:
#                             self.ask = ask

#                     self.last_update = time.time()

#                 elif message_type == "trades":
#                     raw_price = data.get("p")
#                     if raw_price is not None:
#                         price = float(raw_price)
#                         if price > 0:
#                             self.last_price = price
#                             self.last_update = time.time()

#         except (ValueError, TypeError, json.JSONDecodeError) as exc:
#             print(f"[WS MESSAGE WARNING] {exc}")

#     def on_error(self, ws, error):
#         print(f"[WS ERROR] {error}")

#     def on_close(self, ws, close_status_code, close_msg):
#         print(
#             f"[WS CLOSED] code={close_status_code} message={close_msg}"
#         )

#     def run(self):
#         while not self.stop_event.is_set():
#             try:
#                 app = websocket.WebSocketApp(
#                     WEBSOCKET_URL,
#                     on_open=self.on_open,
#                     on_message=self.on_message,
#                     on_error=self.on_error,
#                     on_close=self.on_close,
#                 )
#                 app.run_forever(
#                     ping_interval=WEBSOCKET_PING_INTERVAL,
#                     ping_timeout=WEBSOCKET_PING_TIMEOUT,
#                 )
#             except Exception as exc:
#                 print(f"[WS CONNECTION ERROR] {exc}")

#             if not self.stop_event.is_set():
#                 print(
#                     f"[WS RECONNECT] Retrying in {RECONNECT_SECONDS} seconds..."
#                 )
#                 self.stop_event.wait(RECONNECT_SECONDS)

#     def start(self):
#         self.thread = threading.Thread(
#             target=self.run,
#             name="TradeMonitorWebSocket",
#             daemon=True,
#         )
#         self.thread.start()

#     def snapshot(self):
#         with self.lock:
#             age = None
#             if self.last_update is not None:
#                 age = round(time.time() - self.last_update, 1)
#             return {
#                 "bid": self.bid,
#                 "ask": self.ask,
#                 "last_price": self.last_price,
#                 "age_seconds": age,
#             }

#     def stop(self):
#         self.stop_event.set()
#         if self.ws:
#             try:
#                 self.ws.close()
#             except Exception:
#                 pass


# # ============================================================
# # TRADE MONITOR
# # ============================================================

# class TradeMonitor:

#     def __init__(self, trade):
#         self.trade = trade

#         # Lock this trade's contract for the monitor's lifetime.
#         self.symbol = trade["symbol"]
#         self.product_id = trade["product_id"]

#         self.price_feed = OptionPriceFeed(self.symbol)

#     def print_header(self):
#         print("\n" + "=" * 76)
#         print("DELTA TRADE MONITOR — READ ONLY")
#         print("=" * 76)
#         print(f"Symbol             : {self.symbol}")
#         print(f"Product ID         : {self.product_id}")
#         print(f"Entry Order ID     : {self.trade['entry_order_id']}")
#         print(f"Stop Loss Order ID : {self.trade['stop_loss_order_id']}")
#         print(f"Target Order ID    : {self.trade['target_order_id']}")
#         print(f"Saved Trade Status : {self.trade.get('saved_status')}")
#         print(f"Started            : {now_ist()}")
#         print("-" * 76)
#         print("Order placement: DISABLED")
#         print("Order cancellation: DISABLED")
#         print("Trade JSON updates: DISABLED")
#         print("=" * 76)

#     def poll_exchange(self):
#         entry = get_order(self.trade["entry_order_id"])
#         stop = get_order(self.trade["stop_loss_order_id"])
#         target = get_order(self.trade["target_order_id"])
#         position = get_position(self.product_id)

#         raw_size = position.get("size", 0) if position else 0
#         position_size = int(raw_size or 0)

#         return entry, stop, target, position, position_size

#     def print_status(self, entry, stop, target, position, position_size):
#         prices = self.price_feed.snapshot()

#         print("\n" + "-" * 76)
#         print(f"MONITOR UPDATE | {now_ist()}")
#         print("-" * 76)
#         print(
#             f"OPTION PRICE | Last={prices['last_price'] if prices['last_price'] is not None else '-'} "
#             f"| Bid={prices['bid'] if prices['bid'] is not None else '-'} "
#             f"| Ask={prices['ask'] if prices['ask'] is not None else '-'} "
#             f"| Feed age={prices['age_seconds']}s"
#         )

#         print_order_line("ENTRY", self.trade["entry_order_id"], entry)
#         print_order_line("STOP LOSS", self.trade["stop_loss_order_id"], stop)
#         print_order_line("TARGET", self.trade["target_order_id"], target)

#         exchange_entry = position.get("entry_price") if position else None
#         print(
#             f"POSITION   Size={position_size} "
#             f"| Exchange entry price={exchange_entry or '-'}"
#         )

#         stop_state = str(stop.get("state", "")).lower()
#         target_state = str(target.get("state", "")).lower()

#         if position_size < 0:
#             print(
#                 "[WARNING] Exchange reports a SHORT position. "
#                 "Manual review required."
#             )
#         elif position_size == 0:
#             if stop_state == "closed" or target_state == "closed":
#                 print(
#                     "[POSITION FLAT] An exit order is closed and the "
#                     "exchange position is zero."
#                 )
#             else:
#                 print(
#                     "[POSITION FLAT] Exchange position is zero. Check "
#                     "whether it was closed manually or exits remain active."
#                 )
#         else:
#             if stop_state == "closed" or target_state == "closed":
#                 print(
#                     "[CRITICAL REVIEW] An exit order is closed, but the "
#                     "exchange still reports an open position. "
#                     "No sibling order has been cancelled."
#                 )
#             else:
#                 print("[POSITION OPEN] Exchange confirms a non-zero position.")

#         if stop_state in ("open", "pending") and target_state in ("open", "pending"):
#             print("[EXITS] Both conditional exit orders remain active.")
#         elif stop_state == "closed" and target_state in ("open", "pending"):
#             print(
#                 "[EXITS] Stop-loss is closed; target remains active. "
#                 "No automatic cancellation performed."
#             )
#         elif target_state == "closed" and stop_state in ("open", "pending"):
#             print(
#                 "[EXITS] Target is closed; stop-loss remains active. "
#                 "No automatic cancellation performed."
#             )

#     def run(self):
#         self.print_header()
#         self.price_feed.start()

#         try:
#             while True:
#                 try:
#                     result = self.poll_exchange()
#                     self.print_status(*result)
#                 except Exception as exc:
#                     print(
#                         f"\n[REST MONITOR ERROR] {exc}\n"
#                         "Retrying on the next polling cycle."
#                     )

#                 time.sleep(REST_POLL_SECONDS)

#         except KeyboardInterrupt:
#             print("\n[STOP] Keyboard interrupt received.")

#         finally:
#             self.price_feed.stop()
#             print(
#                 "[STOPPED] Trade Monitor stopped. No orders were changed."
#             )


# # ============================================================
# # MAIN
# # ============================================================

# def main():
#     trade = get_active_trade_context()
#     TradeMonitor(trade).run()


# if __name__ == "__main__":
#     try:
#         main()
#     except Exception as exc:
#         print(f"\n[STARTUP ERROR] {exc}")
#         raise








"""
Trade Monitor — Delta Exchange India
READ-ONLY monitor for one saved trade.

Market prices: public WebSocket (ob_l1 + trades).
Order/position events: authenticated private WebSocket (orders + positions).
REST: startup baseline + periodic reconciliation only.

No order placement, cancellation, editing, or trade-file modification.
Replace get_active_trade_context() later to connect a strategy/provider.
The opened trade's symbol/product_id remain locked for its lifetime.
"""

import hashlib
import hmac
import json
import os
import sys
import threading
import time
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import websocket

# ============================================================
# PROJECT PATHS AND IMPORTS
# ============================================================

MODULE_DIR = Path(__file__).resolve().parent
PROJECT_DIR = MODULE_DIR.parent
DATA_DIR = PROJECT_DIR / "data"

os.chdir(MODULE_DIR)
if str(MODULE_DIR) not in sys.path:
    sys.path.insert(0, str(MODULE_DIR))

from client import DeltaClient
from config import settings


# ============================================================
# CONFIGURATION
# ============================================================

TRADE_FILE = DATA_DIR / "test_trade.json"

# Public market-data socket and authenticated private account socket
PUBLIC_WEBSOCKET_URL = "wss://public-socket.india.delta.exchange"
PRIVATE_WEBSOCKET_URL = "wss://socket.india.delta.exchange"

# REST is now a reconciliation mechanism, not the primary event feed.
REST_RECONCILE_SECONDS = 30
DISPLAY_REFRESH_SECONDS = 2

RECONNECT_SECONDS = 5
WEBSOCKET_PING_INTERVAL = 25
WEBSOCKET_PING_TIMEOUT = 10

IST = ZoneInfo("Asia/Kolkata")


# ============================================================
# SYMBOL / TRADE SOURCE ADAPTER
# ============================================================

def get_active_trade_context():
    """
    Current source: data/test_trade.json

    FUTURE INTEGRATION:
    Replace only this function with a strategy/Trade_Manager provider.

    Required fields:
        symbol, product_id, entry_order_id,
        stop_loss_order_id, target_order_id

    The returned symbol is locked for this opened trade. Do not
    follow the strategy's next selected symbol while monitoring it.
    """

    if not TRADE_FILE.exists():
        raise FileNotFoundError(f"Trade record not found: {TRADE_FILE}")

    with TRADE_FILE.open("r", encoding="utf-8") as file:
        saved = json.load(file)

    context = {
        "symbol": saved.get("symbol") or saved.get("product_symbol"),
        "product_id": saved.get("product_id"),
        "entry_order_id": saved.get("entry_order_id"),
        "stop_loss_order_id": saved.get("stop_loss_order_id"),
        "target_order_id": saved.get("target_order_id"),
        "entry_price": saved.get("entry_price"),
        "filled_quantity": saved.get("filled_quantity"),
        "saved_status": saved.get("status"),
    }

    required = (
        "symbol",
        "product_id",
        "entry_order_id",
        "stop_loss_order_id",
        "target_order_id",
    )
    missing = [
        field for field in required
        if context.get(field) in (None, "")
    ]
    if missing:
        raise ValueError(
            "Trade record is missing required fields: "
            + ", ".join(missing)
        )

    context["symbol"] = str(context["symbol"])
    context["product_id"] = int(context["product_id"])
    context["entry_order_id"] = int(context["entry_order_id"])
    context["stop_loss_order_id"] = int(context["stop_loss_order_id"])
    context["target_order_id"] = int(context["target_order_id"])

    return context


# ============================================================
# DELTA REST API — READ-ONLY RECONCILIATION
# ============================================================

client = DeltaClient()


def authenticated_get(path, params=None):
    response = client.request(
        method="GET",
        path=path,
        params=params,
        authenticated=True,
    )
    if not isinstance(response, dict) or not response.get("success"):
        raise RuntimeError(f"Delta API GET failed for {path}: {response}")
    return response.get("result")


def get_order(order_id):
    result = authenticated_get(f"/v2/orders/{int(order_id)}")
    if not isinstance(result, dict):
        raise RuntimeError(
            f"Unexpected order response for order {order_id}: {result}"
        )
    return result


def get_position(product_id):
    result = authenticated_get(
        "/v2/positions",
        params={"product_id": int(product_id)},
    )

    if isinstance(result, list):
        matching = [
            item for item in result
            if int(item.get("product_id") or 0) == int(product_id)
        ]
        return matching[0] if matching else {"size": 0}

    if isinstance(result, dict):
        return result

    return {"size": 0}


# ============================================================
# DISPLAY HELPERS
# ============================================================

def now_ist():
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")


def print_order_line(label, order_id, order):
    order = order or {}
    state = str(order.get("state", "UNKNOWN")).lower()
    side = order.get("side", "-")
    size = order.get("size", "-")
    unfilled = order.get("unfilled_size", "-")

    extra = ""
    trigger = order.get("stop_price")
    if trigger is None:
        trigger = order.get("trigger_price")
    if trigger is not None:
        extra = (
            f" | Trigger={trigger}"
            f" | Limit={order.get('limit_price', '-')}"
        )

    print(
        f"{label:<10} ID={order_id} | State={state:<10} "
        f"| Side={side} | Size={size} | Unfilled={unfilled}{extra}"
    )


# ============================================================
# PUBLIC OPTION PRICE WEBSOCKET
# ============================================================

class OptionPriceFeed:
    """
    Public feed:
      ob_l1   -> best bid/ask
      trades  -> last traded price
    """

    def __init__(self, symbol):
        self.symbol = symbol
        self.lock = threading.Lock()
        self.bid = None
        self.ask = None
        self.last_price = None
        self.last_update = None
        self.connected = False
        self.ws = None
        self.thread = None
        self.stop_event = threading.Event()

    def on_open(self, ws):
        self.ws = ws
        self.connected = True
        message = {
            "type": "subscribe",
            "payload": {
                "channels": [
                    {"name": "ob_l1", "symbols": [self.symbol]},
                    {"name": "trades", "symbols": [self.symbol]},
                ]
            },
        }
        ws.send(json.dumps(message))
        print(f"[PUBLIC WS] Connected; subscribed to {self.symbol}")

    def on_message(self, ws, message):
        try:
            data = json.loads(message)
            if data.get("sy") != self.symbol:
                return

            message_type = data.get("type")

            with self.lock:
                if message_type == "ob_l1":
                    raw_bid = data.get("bp")
                    raw_ask = data.get("ap")

                    if raw_bid is not None:
                        bid = float(raw_bid)
                        if bid > 0:
                            self.bid = bid

                    if raw_ask is not None:
                        ask = float(raw_ask)
                        if ask > 0:
                            self.ask = ask

                    self.last_update = time.time()

                elif message_type == "trades":
                    raw_price = data.get("p")
                    if raw_price is not None:
                        price = float(raw_price)
                        if price > 0:
                            self.last_price = price
                            self.last_update = time.time()

        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            print(f"[PUBLIC WS MESSAGE WARNING] {exc}")

    def on_error(self, ws, error):
        print(f"[PUBLIC WS ERROR] {error}")

    def on_close(self, ws, close_status_code, close_msg):
        self.connected = False
        print(
            f"[PUBLIC WS CLOSED] code={close_status_code} message={close_msg}"
        )

    def run(self):
        while not self.stop_event.is_set():
            try:
                app = websocket.WebSocketApp(
                    PUBLIC_WEBSOCKET_URL,
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                )
                self.ws = app
                app.run_forever(
                    ping_interval=WEBSOCKET_PING_INTERVAL,
                    ping_timeout=WEBSOCKET_PING_TIMEOUT,
                )
            except Exception as exc:
                self.connected = False
                print(f"[PUBLIC WS CONNECTION ERROR] {exc}")

            if not self.stop_event.is_set():
                print(
                    f"[PUBLIC WS RECONNECT] Waiting {RECONNECT_SECONDS}s..."
                )
                self.stop_event.wait(RECONNECT_SECONDS)

    def start(self):
        self.thread = threading.Thread(
            target=self.run,
            name="TradeMonitorPublicWS",
            daemon=True,
        )
        self.thread.start()

    def snapshot(self):
        with self.lock:
            age = None
            if self.last_update is not None:
                age = round(time.time() - self.last_update, 1)
            return {
                "connected": self.connected,
                "bid": self.bid,
                "ask": self.ask,
                "last_price": self.last_price,
                "age_seconds": age,
            }

    def stop(self):
        self.stop_event.set()
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass


# ============================================================
# PRIVATE AUTHENTICATED ORDER + POSITION WEBSOCKET
# ============================================================

class PrivateAccountFeed:
    """
    Authenticated private feed for this one option symbol.

    Subscribes only to:
      - orders
      - positions

    Uses current Delta key-auth. No trading actions are implemented.
    Order sequence gaps are flagged so REST reconciliation can repair state.
    """

    def __init__(self, symbol, product_id, tracked_order_ids):
        self.symbol = symbol
        self.product_id = int(product_id)
        self.tracked_order_ids = {int(value) for value in tracked_order_ids}

        self.api_key = settings.DELTA_API_KEY
        self.api_secret = settings.DELTA_API_SECRET
        if not self.api_key or not self.api_secret:
            raise RuntimeError(
                "Delta API credentials are missing in config settings."
            )

        self.lock = threading.RLock()
        self.orders = {}
        self.position = {"size": 0}
        self.position_snapshot_received = False
        self.connected = False
        self.authenticated = False
        self.subscribed_orders = False
        self.subscribed_positions = False
        self.last_message_time = None
        self.last_error = None
        self.order_seq_no = None
        self.sequence_gap = False

        self.ws = None
        self.thread = None
        self.stop_event = threading.Event()

    @staticmethod
    def _signature(secret, message):
        return hmac.new(
            secret.encode("utf-8"),
            message.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _send_authentication(self, ws):
        timestamp = str(int(time.time()))
        signature = self._signature(
            self.api_secret,
            "GET" + timestamp + "/live",
        )
        ws.send(json.dumps({
            "type": "key-auth",
            "payload": {
                "api-key": self.api_key,
                "signature": signature,
                "timestamp": int(timestamp),
            },
        }))

    def _send_subscriptions(self, ws):
        ws.send(json.dumps({
            "type": "subscribe",
            "payload": {
                "channels": [
                    {"name": "orders", "symbols": [self.symbol]},
                    {"name": "positions", "symbols": [self.symbol]},
                ]
            },
        }))

    def on_open(self, ws):
        with self.lock:
            self.connected = True
            self.authenticated = False
            self.subscribed_orders = False
            self.subscribed_positions = False
            self.last_error = None
            self.order_seq_no = None
        print("[PRIVATE WS] Connected; authenticating...")
        self._send_authentication(ws)

    def _record_message(self):
        with self.lock:
            self.last_message_time = time.time()

    def _apply_order(self, order, action="update"):
        if not isinstance(order, dict):
            return

        order_id = order.get("order_id", order.get("id"))
        try:
            order_id = int(order_id)
        except (TypeError, ValueError):
            return

        if order_id not in self.tracked_order_ids:
            return

        with self.lock:
            existing = dict(self.orders.get(order_id, {}))
            existing.update(order)
            existing["id"] = order_id

            if action == "delete" and not existing.get("state"):
                existing["state"] = "cancelled"

            self.orders[order_id] = existing

    def _handle_orders(self, message):
        action = message.get("action")

        if action == "snapshot":
            meta = message.get("meta") or {}
            snapshot_seq = meta.get("seq_no")
            with self.lock:
                if snapshot_seq is not None:
                    try:
                        self.order_seq_no = int(snapshot_seq)
                    except (TypeError, ValueError):
                        self.order_seq_no = None
                # A new authoritative snapshot starts a fresh sequence baseline.
                self.sequence_gap = False

            for order in message.get("result") or []:
                self._apply_order(order, action="snapshot")
            return

        seq = message.get("seq_no")
        if seq is not None:
            try:
                seq = int(seq)
                with self.lock:
                    previous = self.order_seq_no
                    if previous is not None and seq != previous + 1:
                        self.sequence_gap = True
                        self.last_error = (
                            f"Order sequence gap: expected {previous + 1}, got {seq}"
                        )
                    self.order_seq_no = seq
            except (TypeError, ValueError):
                pass

        self._apply_order(message, action=action or "update")

    def _handle_positions(self, message):
        action = message.get("action")

        if action == "snapshot":
            matching = None
            for position in message.get("result") or []:
                if (
                    position.get("symbol") == self.symbol
                    or int(position.get("product_id") or 0) == self.product_id
                ):
                    matching = position
                    break

            with self.lock:
                self.position = dict(matching) if matching else {"size": 0}
                self.position_snapshot_received = True
            return

        event_symbol = message.get("symbol")
        event_product_id = message.get("product_id")
        if event_symbol != self.symbol:
            try:
                if int(event_product_id or 0) != self.product_id:
                    return
            except (TypeError, ValueError):
                return

        with self.lock:
            if action == "delete":
                self.position = {"size": 0, "symbol": self.symbol,
                                 "product_id": self.product_id}
            else:
                updated = dict(self.position)
                updated.update(message)
                self.position = updated
            self.position_snapshot_received = True

    def on_message(self, ws, raw_message):
        try:
            message = json.loads(raw_message)
        except (TypeError, json.JSONDecodeError):
            with self.lock:
                self.last_error = "Private WebSocket returned invalid JSON"
            return

        if not isinstance(message, dict):
            return

        self._record_message()
        message_type = message.get("type")

        if message_type == "heartbeat":
            return

        if message_type == "key-auth":
            if message.get("success") is True:
                with self.lock:
                    self.authenticated = True
                print("[PRIVATE WS] Authentication successful.")
                # Ask Delta for its periodic heartbeat so connection health
                # can be observed even when the account has no order changes.
                ws.send(json.dumps({"type": "enable_heartbeat"}))
                self._send_subscriptions(ws)
            else:
                status = message.get("status") or "authentication_failed"
                with self.lock:
                    self.last_error = str(status)
                    self.authenticated = False
                print(f"[PRIVATE WS AUTH ERROR] {status}")
                ws.close()
            return

        if message_type == "subscriptions":
            channels = message.get("channels") or []
            orders_ok = any(
                isinstance(channel, dict)
                and channel.get("name") == "orders"
                and not channel.get("error")
                and self.symbol in (channel.get("symbols") or [])
                for channel in channels
            )
            positions_ok = any(
                isinstance(channel, dict)
                and channel.get("name") == "positions"
                and not channel.get("error")
                and self.symbol in (channel.get("symbols") or [])
                for channel in channels
            )

            with self.lock:
                self.subscribed_orders = orders_ok
                self.subscribed_positions = positions_ok
                if not orders_ok or not positions_ok:
                    self.last_error = "Private subscription acknowledgement incomplete"

            if orders_ok and positions_ok:
                print(
                    f"[PRIVATE WS] Subscribed to orders + positions: {self.symbol}"
                )
            else:
                print(
                    "[PRIVATE WS SUBSCRIPTION WARNING] "
                    f"orders={orders_ok}, positions={positions_ok}; "
                    f"response={message}"
                )
            return

        if message_type == "orders":
            if message.get("symbol") != self.symbol:
                return
            self._handle_orders(message)
            return

        if message_type == "positions":
            self._handle_positions(message)
            return

    def on_error(self, ws, error):
        with self.lock:
            self.last_error = str(error)
        print(f"[PRIVATE WS ERROR] {error}")

    def on_close(self, ws, close_status_code, close_msg):
        with self.lock:
            self.connected = False
            self.authenticated = False
            self.subscribed_orders = False
            self.subscribed_positions = False
        print(
            f"[PRIVATE WS CLOSED] code={close_status_code} message={close_msg}"
        )

    def run(self):
        while not self.stop_event.is_set():
            try:
                app = websocket.WebSocketApp(
                    PRIVATE_WEBSOCKET_URL,
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                )
                self.ws = app
                app.run_forever(
                    ping_interval=WEBSOCKET_PING_INTERVAL,
                    ping_timeout=WEBSOCKET_PING_TIMEOUT,
                )
            except Exception as exc:
                with self.lock:
                    self.connected = False
                    self.last_error = str(exc)
                print(f"[PRIVATE WS CONNECTION ERROR] {exc}")

            if not self.stop_event.is_set():
                print(
                    f"[PRIVATE WS RECONNECT] Waiting {RECONNECT_SECONDS}s..."
                )
                self.stop_event.wait(RECONNECT_SECONDS)

    def start(self):
        self.thread = threading.Thread(
            target=self.run,
            name="TradeMonitorPrivateWS",
            daemon=True,
        )
        self.thread.start()

    def snapshot(self):
        with self.lock:
            age = None
            if self.last_message_time is not None:
                age = round(time.time() - self.last_message_time, 1)
            return {
                "connected": self.connected,
                "authenticated": self.authenticated,
                "subscribed_orders": self.subscribed_orders,
                "subscribed_positions": self.subscribed_positions,
                "last_message_age": age,
                "last_error": self.last_error,
                "sequence_gap": self.sequence_gap,
                "orders": deepcopy(self.orders),
                "position": deepcopy(self.position),
                "position_snapshot_received": self.position_snapshot_received,
            }

    def stop(self):
        self.stop_event.set()
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass


# ============================================================
# TRADE MONITOR
# ============================================================

class TradeMonitor:

    def __init__(self, trade):
        self.trade = trade

        # Lock this trade's contract for the monitor's lifetime.
        self.symbol = trade["symbol"]
        self.product_id = trade["product_id"]

        self.price_feed = OptionPriceFeed(self.symbol)
        self.private_feed = PrivateAccountFeed(
            symbol=self.symbol,
            product_id=self.product_id,
            tracked_order_ids=(
                trade["entry_order_id"],
                trade["stop_loss_order_id"],
                trade["target_order_id"],
            ),
        )

        self.state_lock = threading.RLock()
        self.order_state = {}
        self.position_state = {"size": 0}
        self.last_rest_reconcile = 0.0

    def print_header(self):
        print("\n" + "=" * 80)
        print("DELTA TRADE MONITOR — READ ONLY")
        print("=" * 80)
        print(f"Symbol             : {self.symbol}")
        print(f"Product ID         : {self.product_id}")
        print(f"Entry Order ID     : {self.trade['entry_order_id']}")
        print(f"Stop Loss Order ID : {self.trade['stop_loss_order_id']}")
        print(f"Target Order ID    : {self.trade['target_order_id']}")
        print(f"Saved Trade Status : {self.trade.get('saved_status')}")
        print(f"Started            : {now_ist()}")
        print("-" * 80)
        print("Market prices      : PUBLIC WEBSOCKET")
        print("Orders + position  : PRIVATE WEBSOCKET")
        print(f"REST reconciliation: every {REST_RECONCILE_SECONDS} seconds")
        print("Order placement    : DISABLED")
        print("Order cancellation : DISABLED")
        print("Trade JSON updates : DISABLED")
        print("=" * 80)

    def reconcile_exchange(self):
        """
        Read-only REST baseline/reconciliation.
        Four GET requests are made per reconciliation cycle.
        """
        entry = get_order(self.trade["entry_order_id"])
        stop = get_order(self.trade["stop_loss_order_id"])
        target = get_order(self.trade["target_order_id"])
        position = get_position(self.product_id)

        with self.state_lock:
            self.order_state[self.trade["entry_order_id"]] = entry
            self.order_state[self.trade["stop_loss_order_id"]] = stop
            self.order_state[self.trade["target_order_id"]] = target
            self.position_state = position or {"size": 0}

        self.last_rest_reconcile = time.time()

    def merge_private_events(self):
        feed = self.private_feed.snapshot()

        with self.state_lock:
            for order_id, order in feed["orders"].items():
                current = dict(self.order_state.get(order_id, {}))
                current.update(order)
                self.order_state[order_id] = current

            # Private position snapshots/updates are event-driven.
            # REST reconciliation remains the recovery source on gaps/disconnects.
            if feed["position_snapshot_received"]:
                self.position_state = dict(feed["position"])

    def get_display_state(self):
        self.merge_private_events()
        with self.state_lock:
            return (
                deepcopy(self.order_state.get(self.trade["entry_order_id"], {})),
                deepcopy(self.order_state.get(self.trade["stop_loss_order_id"], {})),
                deepcopy(self.order_state.get(self.trade["target_order_id"], {})),
                deepcopy(self.position_state),
            )

    def print_status(self):
        entry, stop, target, position = self.get_display_state()
        prices = self.price_feed.snapshot()
        private = self.private_feed.snapshot()

        raw_size = position.get("size", 0) if position else 0
        position_size = int(raw_size or 0)

        print("\n" + "-" * 80)
        print(f"MONITOR UPDATE | {now_ist()}")
        print("-" * 80)

        print(
            f"OPTION PRICE | Last={prices['last_price'] if prices['last_price'] is not None else '-'} "
            f"| Bid={prices['bid'] if prices['bid'] is not None else '-'} "
            f"| Ask={prices['ask'] if prices['ask'] is not None else '-'} "
            f"| Feed age={prices['age_seconds']}s "
            f"| WS={'CONNECTED' if prices['connected'] else 'DISCONNECTED'}"
        )

        private_ready = (
            private["connected"]
            and private["authenticated"]
            and private["subscribed_orders"]
            and private["subscribed_positions"]
        )
        print(
            "PRIVATE FEED | "
            f"{'READY' if private_ready else 'NOT READY'} "
            f"| Connected={private['connected']} "
            f"| Auth={private['authenticated']} "
            f"| Orders={private['subscribed_orders']} "
            f"| Positions={private['subscribed_positions']} "
            f"| Message age={private['last_message_age']}s"
        )
        if private["sequence_gap"]:
            print(
                "[PRIVATE WS WARNING] Order sequence gap detected; "
                "REST reconciliation is required."
            )
        if private["last_error"]:
            print(f"[PRIVATE WS DETAIL] {private['last_error']}")

        print_order_line("ENTRY", self.trade["entry_order_id"], entry)
        print_order_line("STOP LOSS", self.trade["stop_loss_order_id"], stop)
        print_order_line("TARGET", self.trade["target_order_id"], target)

        exchange_entry = position.get("entry_price") if position else None
        print(
            f"POSITION   Size={position_size} "
            f"| Exchange entry price={exchange_entry or '-'}"
        )

        stop_state = str(stop.get("state", "")).lower()
        target_state = str(target.get("state", "")).lower()

        if position_size < 0:
            print(
                "[WARNING] Exchange reports a SHORT position. "
                "Manual review required."
            )
        elif position_size == 0:
            if stop_state == "closed" or target_state == "closed":
                print(
                    "[POSITION FLAT] An exit order is closed and the "
                    "exchange position is zero."
                )
            else:
                print(
                    "[POSITION FLAT] Exchange position is zero. Check "
                    "whether it was closed manually or exits remain active."
                )
        else:
            if stop_state == "closed" or target_state == "closed":
                print(
                    "[CRITICAL REVIEW] An exit order is closed, but the "
                    "exchange still reports an open position. "
                    "No sibling order has been cancelled."
                )
            else:
                print("[POSITION OPEN] Exchange confirms a non-zero position.")

        if stop_state in ("open", "pending") and target_state in ("open", "pending"):
            print("[EXITS] Both conditional exit orders remain active.")
        elif stop_state == "closed" and target_state in ("open", "pending"):
            print(
                "[EXITS] Stop-loss is closed; target remains active. "
                "No automatic cancellation performed."
            )
        elif target_state == "closed" and stop_state in ("open", "pending"):
            print(
                "[EXITS] Target is closed; stop-loss remains active. "
                "No automatic cancellation performed."
            )

        elapsed = (
            round(time.time() - self.last_rest_reconcile, 1)
            if self.last_rest_reconcile else None
        )
        print(
            f"REST RECONCILIATION | Last={elapsed}s ago "
            f"| Interval={REST_RECONCILE_SECONDS}s"
        )

    def run(self):
        self.print_header()

        # Establish a REST baseline before WebSocket snapshots/events begin.
        self.last_rest_reconcile = time.time()
        try:
            print("[REST] Performing initial read-only reconciliation...")
            self.reconcile_exchange()
            print("[REST] Initial reconciliation successful.")
        except Exception as exc:
            print(f"[REST STARTUP WARNING] {exc}")

        self.price_feed.start()
        self.private_feed.start()

        try:
            while True:
                now = time.time()

                # Periodic fallback/reconciliation; no 2-second REST polling.
                if now - self.last_rest_reconcile >= REST_RECONCILE_SECONDS:
                    try:
                        self.reconcile_exchange()
                    except Exception as exc:
                        print(f"[REST RECONCILIATION ERROR] {exc}")

                self.print_status()
                time.sleep(DISPLAY_REFRESH_SECONDS)

        except KeyboardInterrupt:
            print("\n[STOP] Keyboard interrupt received.")

        finally:
            self.price_feed.stop()
            self.private_feed.stop()
            print(
                "[STOPPED] Trade Monitor stopped. No orders were changed."
            )


# ============================================================
# MAIN
# ============================================================

def main():
    trade = get_active_trade_context()
    TradeMonitor(trade).run()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\n[STARTUP ERROR] {exc}")
        raise