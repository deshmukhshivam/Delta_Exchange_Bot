"""
BTC PUT Buy — Manually ON/OFF
Standalone Delta Exchange India strategy.

Run this file directly from VS Code's "Run Python File" button.
The strategy uses the project's existing Delta_Exchange modules.

LIVE-TRADING-ONLY VERSION:
- This file contains no paper-trading or dry-run execution path.
- Live order submission requires LIVE_TRADING=true in the project config.
- New entries start DISABLED. Type ON in the terminal to permit new entries.
- Type OFF to pause new entries, STATUS to inspect, QUIT to stop when flat.
- Review the exchange order and risk logic before authorizing real funds.
"""

import os
import sys
import json
import time
import math
import threading
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import websocket
from decimal import Decimal

# ============================================================
# PROJECT PATHS
# ============================================================

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE_DIR)
sys.path.insert(0, os.path.join(BASE_DIR, "Delta_Exchange"))

from client import DeltaClient
from config import settings
from expiry_selector import get_available_expiries, select_expiry_date
from options_chain import refresh_selected_contracts


# ============================================================
# STRATEGY SETTINGS — EDIT THESE VALUES WHEN REQUIRED
# ============================================================

STRATEGY_NAME = "BTC PUT Buy — Manually ON/OFF"

BTC_SYMBOL = "BTCUSD"
WEBSOCKET_URL = "wss://public-socket.india.delta.exchange"

QUANTITY_LOTS = 1                 # Change this to the desired lot quantity.
ITM_POINTS = 300                  # PUT strike is approximately 300 BTC points ITM.
EXPIRY_DAYS_FORWARD = 1           # Prefer tomorrow; helper selects next available expiry.
RSI_PERIOD = 14                   # Standard RSI period.
RSI_ENTRY_LEVEL = 5.0              # Enter when completed 1m PUT RSI is strictly above 5.
OPTION_TIMEFRAME = "1m"
OPTION_CANDLE_SECONDS = 60

STOP_LOSS_POINTS = Decimal("200")  # Premium points below entry.
TARGET_POINTS = Decimal("600")     # Premium points above entry.
BRACKET_LIMIT_GAP = Decimal("0.1")

MAX_QUOTE_AGE_SECONDS = 8
HISTORY_CANDLES = 250
POSITION_CHECK_SECONDS = 2

MANUAL_TRADING_ON_AT_START = False  # Type ON after checking status to permit new live entries.
LIVE_TRADING_REQUIRED = True

DATA_DIR = os.path.join(BASE_DIR, "data")
STATE_FILE = os.path.join(DATA_DIR, "btc_put_manual_state.json")

IST = ZoneInfo("Asia/Kolkata")

# Refresh the 300-point ITM contract after each completed BTC 5m candle,
# but never change the contract while this strategy has an open position.
REFRESH_CONTRACT_EVERY_BTC_5M_CLOSE = True


# ============================================================
# DELTA API HELPERS
# ============================================================

client = DeltaClient()


def api_request(method, path, params=None, payload=None, authenticated=True):
    """Call Delta API and return its result field."""
    method = method.upper()

    response = client.request(
        method=method,
        path=path,
        params=params,
        payload=payload,
        authenticated=authenticated,
    )

    if not isinstance(response, dict) or not response.get("success"):
        raise RuntimeError(f"Delta API error on {method} {path}: {response}")

    return response.get("result")


def public_api(path, params=None):
    return api_request(
        "GET", path, params=params, authenticated=False
    ) or []


def authenticated_api(method, path, params=None, payload=None):
    return api_request(
        method, path, params=params, payload=payload, authenticated=True
    )


def normalize_timestamp(value):
    value = float(value)
    if value > 10**14:
        value /= 1_000_000
    elif value > 10**12:
        value /= 1_000
    return value


def ist_text(timestamp):
    return datetime.fromtimestamp(
        float(timestamp), timezone.utc
    ).astimezone(IST).strftime("%Y-%m-%d %H:%M:%S IST")


# ============================================================
# RSI(14) — WILDER'S STANDARD RSI
# ============================================================

def calculate_rsi(candles, period=RSI_PERIOD):
    """
    Calculate RSI from completed candle closes.
    Returns None until enough completed candles are available.
    """
    closes = [float(item["close"]) for item in candles]

    if len(closes) < period + 1:
        return None

    changes = [
        closes[index] - closes[index - 1]
        for index in range(1, len(closes))
    ]

    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]

    average_gain = sum(gains[:period]) / period
    average_loss = sum(losses[:period]) / period

    for index in range(period, len(gains)):
        average_gain = (
            (average_gain * (period - 1)) + gains[index]
        ) / period
        average_loss = (
            (average_loss * (period - 1)) + losses[index]
        ) / period

    if average_loss == 0:
        return 100.0 if average_gain > 0 else 50.0

    relative_strength = average_gain / average_loss
    return 100.0 - (100.0 / (1.0 + relative_strength))


# ============================================================
# CANDLE FEED — HISTORICAL + LIVE TRADE-BUILT CANDLES
# ============================================================

class CandleFeed:
    def __init__(self, symbol, timeframe, seconds, history_count=HISTORY_CANDLES):
        self.symbol = symbol
        self.timeframe = timeframe
        self.seconds = seconds
        self.candles = deque(maxlen=1500)
        self.active = None
        self.callback = None
        self.lock = threading.RLock()
        self.load_history(history_count)

    def load_history(self, count):
        now = time.time()
        start = int(now - self.seconds * (count + 3))

        rows = public_api(
            "/v2/history/candles",
            {
                "resolution": self.timeframe,
                "symbol": self.symbol,
                "start": start,
                "end": int(now),
            },
        )

        completed = []
        for row in rows:
            raw_time = row.get("time", row.get("timestamp"))
            if raw_time is None:
                continue

            candle_start = int(normalize_timestamp(raw_time))
            if candle_start + self.seconds > now:
                continue

            completed.append({
                "time": candle_start,
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row.get("volume", 0) or 0),
            })

        completed.sort(key=lambda candle: candle["time"])

        with self.lock:
            self.candles.clear()
            self.candles.extend(completed[-count:])

        print(
            f"[HISTORY] {self.symbol} {self.timeframe}: "
            f"{len(self.candles)} completed candles loaded."
        )

    def get_candles(self):
        with self.lock:
            return list(self.candles)

    def on_tick(self, price, timestamp=None):
        price = float(price)
        if not math.isfinite(price) or price <= 0:
            return

        timestamp = normalize_timestamp(
            timestamp if timestamp is not None else time.time()
        )
        candle_start = (
            int(timestamp) // self.seconds
        ) * self.seconds

        completed = None

        with self.lock:
            if self.active is None:
                self.active = {
                    "time": candle_start,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": 0.0,
                }
                return

            if candle_start < self.active["time"]:
                return

            if candle_start == self.active["time"]:
                self.active["high"] = max(self.active["high"], price)
                self.active["low"] = min(self.active["low"], price)
                self.active["close"] = price
                return

            completed = self.active.copy()
            self.candles.append(completed)

            self.active = {
                "time": candle_start,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": 0.0,
            }

        close_timestamp = completed["time"] + self.seconds
        print(
            f"[CANDLE CLOSED] {self.symbol} {self.timeframe} "
            f"| Close time={ist_text(close_timestamp)} "
            f"| O={completed['open']:.2f} "
            f"H={completed['high']:.2f} "
            f"L={completed['low']:.2f} "
            f"C={completed['close']:.2f}"
        )

        if self.callback:
            self.callback(completed)


# ============================================================
# APP STATE — CENTRAL PLACE FOR REAL-TIME SYMBOL / POSITION DATA
# ============================================================

class AppState:
    def __init__(self):
        self.lock = threading.RLock()
        self.values = {
            "trading_enabled": MANUAL_TRADING_ON_AT_START,
            "btc_spot": None,
            "reference_candle": None,
            "reference_low": None,
            "expiry": None,
            "selected_symbol": None,
            "selected_product_id": None,
            "selected_strike": None,
            "option_rsi": None,
            "position": None,
            "last_option_candle_close": None,
        }

    def update(self, **kwargs):
        with self.lock:
            self.values.update(kwargs)

    def get(self, key, default=None):
        with self.lock:
            return self.values.get(key, default)

    def snapshot(self):
        with self.lock:
            return dict(self.values)


# ============================================================
# DEDICATED OPTION-CHAIN FETCHING / EXPIRY / STRIKE SELECTION
# ============================================================

def choose_next_expiry():
    """
    First preference is tomorrow's expiry.
    If no expiry exists tomorrow, select the next available expiry
    on or after tomorrow using the project's expiry selector.
    """
    available_expiries = get_available_expiries()
    if not available_expiries:
        raise RuntimeError("Delta returned no available option expiries.")

    expiry = select_expiry_date(
        available_expiries,
        days_forward=EXPIRY_DAYS_FORWARD,
    )

    if not expiry:
        raise RuntimeError(
            "No expiry found for tomorrow or a later available date."
        )

    return expiry


def fetch_selected_put():
    """
    Fetch the option chain and select the PUT approximately
    300 BTC spot points ITM (PUT strike above BTC spot).
    """
    expiry = choose_next_expiry()

    selected_contracts = refresh_selected_contracts(
        expiry,
        itm_points=ITM_POINTS,
    )

    contract = (selected_contracts or {}).get("put")
    if not contract:
        raise RuntimeError(
            f"No suitable 300-point ITM PUT returned for expiry {expiry}."
        )

    required = ("symbol", "product_id")
    for field in required:
        if contract.get(field) is None:
            raise RuntimeError(
                f"Selected PUT is missing required field: {field}"
            )

    contract = dict(contract)
    contract["product_id"] = int(contract["product_id"])
    contract["strike_price"] = float(
        contract.get("strike_price") or contract.get("strike") or 0
    )

    return expiry, contract


# ============================================================
# MAIN STRATEGY
# ============================================================

class BTCManualPutStrategy:
    def __init__(self):
        os.makedirs(DATA_DIR, exist_ok=True)

        self.app = AppState()
        self.trade_lock = threading.RLock()
        self.stop_event = threading.Event()

        self.ws = None
        self.position = None
        self.trade_history = []

        self.btc_spot = None
        self.btc_reference_feed = None
        self.option_feed = None

        self.selected_contract = None
        self.expiry = None
        self.quotes = {}

        self.last_position_poll = 0.0
        self.last_refresh_day = None
        self.refresh_in_progress = False
        self.last_entry_signal_log = 0.0

        self.load_state()

        # The reference candle is captured once at startup and remains fixed.
        self.capture_btc_reference_candle()

        if self.position:
            self.restore_locked_contract()
            self.reconcile_saved_position()
        else:
            self.refresh_option_contract(initial=True)

        self.print_startup_summary()

    # --------------------------------------------------------
    # STATE FILE — ONLY THIS STRATEGY'S OWN ORDER IDS
    # --------------------------------------------------------

    def save_state(self):
        state = {
            "strategy": STRATEGY_NAME,
            "active_position": self.position,
            "trade_history": self.trade_history[-200:],
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        }

        temporary = STATE_FILE + ".tmp"
        with open(temporary, "w", encoding="utf-8") as file:
            json.dump(state, file, indent=2)
            file.flush()
            os.fsync(file.fileno())

        os.replace(temporary, STATE_FILE)

    def load_state(self):
        self.position = None

        if not os.path.exists(STATE_FILE):
            print("[STATE] No previous state file found.")
            return

        with open(STATE_FILE, "r", encoding="utf-8") as file:
            state = json.load(file)

        if state.get("strategy") != STRATEGY_NAME:
            raise RuntimeError("State file belongs to a different strategy.")

        self.trade_history = state.get("trade_history", [])
        saved_position = state.get("active_position")

        if saved_position and not saved_position.get("simulated", False):
            self.position = saved_position
            print(
                "[RECOVERY] Previous live position found:",
                saved_position.get("symbol"),
            )
            print(
                "[RECOVERY] It will be checked against Delta before "
                "the strategy proceeds."
            )
            return

        if saved_position:
            print("[STATE] Previous simulated position ignored.")
        else:
            print("[STATE] No previous-session active position.")

    def capture_btc_reference_candle(self):
        feed = CandleFeed(
            BTC_SYMBOL,
            "5m",
            300,
            history_count=10,
        )
        candles = feed.get_candles()

        if not candles:
            raise RuntimeError("No completed BTC 5-minute candle was returned.")

        reference = candles[-1].copy()
        close_timestamp = reference["time"] + 300

        self.btc_reference_feed = feed
        self.app.update(
            reference_candle=reference,
            reference_low=float(reference["low"]),
        )

        print("\n========== FIXED BTC REFERENCE CANDLE ==========")
        print("Symbol:", BTC_SYMBOL)
        print("Close time:", ist_text(close_timestamp))
        print(f"Open : {reference['open']:.2f}")
        print(f"High : {reference['high']:.2f}")
        print(f"Low  : {reference['low']:.2f}  <-- ENTRY REFERENCE")
        print(f"Close: {reference['close']:.2f}")
        print("This reference LOW remains fixed until restart.")
        print("================================================\n")

        # We only need future completed BTC 5m candles to refresh the option.
        self.btc_reference_feed.callback = self.on_btc_5m_close

    # --------------------------------------------------------
    # OPTION CONTRACT REFRESH / REAL-TIME SYMBOL UPDATE
    # --------------------------------------------------------

    def refresh_option_contract(self, initial=False):
        with self.trade_lock:
            if self.position:
                print("[CONTRACT] Position is open. Keeping its symbol locked.")
                return

            if self.refresh_in_progress:
                return

            self.refresh_in_progress = True

        try:
            expiry, contract = fetch_selected_put()
            old_symbol = self.app.get("selected_symbol")
            new_symbol = contract["symbol"]

            if old_symbol == new_symbol and self.option_feed is not None:
                self.expiry = expiry
                self.selected_contract = contract
                self.app.update(
                    expiry=expiry,
                    selected_symbol=new_symbol,
                    selected_product_id=contract["product_id"],
                    selected_strike=contract["strike_price"],
                )
                return

            if self.ws and old_symbol:
                self.send_unsubscribe_option(self.ws, old_symbol)

            self.expiry = expiry
            self.selected_contract = contract

            self.app.update(
                expiry=expiry,
                selected_symbol=new_symbol,
                selected_product_id=contract["product_id"],
                selected_strike=contract["strike_price"],
                option_rsi=None,
                last_option_candle_close=None,
            )

            self.quotes.pop(old_symbol, None)

            self.option_feed = CandleFeed(
                new_symbol,
                OPTION_TIMEFRAME,
                OPTION_CANDLE_SECONDS,
                history_count=HISTORY_CANDLES,
            )
            self.option_feed.callback = self.on_option_1m_close

            print("\n========== PUT CONTRACT SELECTED / UPDATED ==========")
            print("Expiry:", expiry)
            print("Symbol:", new_symbol)
            print("Strike:", contract["strike_price"])
            print("Product ID:", contract["product_id"])
            print("ITM distance target:", ITM_POINTS, "BTC points")

            historical = self.option_feed.get_candles()
            if historical:
                last_candle = historical[-1]
                last_close_time = last_candle["time"] + OPTION_CANDLE_SECONDS
                last_rsi = calculate_rsi(historical)
                self.app.update(option_rsi=last_rsi)
                print(
                    f"[UPDATED SYMBOL LAST CLOSE] "
                    f"{ist_text(last_close_time)} | {new_symbol} "
                    f"| Close={last_candle['close']:.4f} "
                    f"| RSI(14)={last_rsi if last_rsi is not None else 'NOT READY'}"
                )
            else:
                print("[UPDATED SYMBOL] Waiting for completed 1-minute candles.")

            print("=====================================================\n")

            if self.ws:
                self.subscribe_option(self.ws)

        finally:
            with self.trade_lock:
                self.refresh_in_progress = False

    def restore_locked_contract(self):
        saved = self.position
        self.expiry = saved.get("expiry")
        self.selected_contract = {
            "symbol": saved["symbol"],
            "product_id": int(saved["product_id"]),
            "strike_price": float(saved.get("strike_price") or 0),
        }

        self.app.update(
            expiry=self.expiry,
            selected_symbol=saved["symbol"],
            selected_product_id=int(saved["product_id"]),
            selected_strike=float(saved.get("strike_price") or 0),
            position=self.position,
        )

        self.option_feed = CandleFeed(
            saved["symbol"],
            OPTION_TIMEFRAME,
            OPTION_CANDLE_SECONDS,
            history_count=HISTORY_CANDLES,
        )
        self.option_feed.callback = self.on_option_1m_close

    # --------------------------------------------------------
    # STARTUP RECONCILIATION — USE ONLY SAVED ORDER IDS
    # --------------------------------------------------------

    def reconcile_saved_position(self, allow_new_entry=False):
        position = self.position

        if not position:
            return

        product_id = int(position["product_id"])
        stop_id = position.get("stop_order_id")
        target_id = position.get("target_order_id")

        if not stop_id or not target_id:
            self.app.update(trading_enabled=False)
            raise RuntimeError(
                "Saved live position is missing its stop-loss or target "
                "order ID. Trading disabled. Verify the position and "
                "orders manually on Delta."
            )

        # Check the actual exchange position before interpreting order states.
        exchange_position = authenticated_api(
            "GET",
            "/v2/positions",
            params={"product_id": product_id},
        )

        if isinstance(exchange_position, list):
            matching = [
                item for item in exchange_position
                if int(item.get("product_id") or 0) == product_id
            ]
            exchange_position = matching[0] if matching else {}

        if not isinstance(exchange_position, dict):
            self.app.update(trading_enabled=False)
            raise RuntimeError(
                "Unexpected Delta position response. "
                "Trading halted for manual verification."
            )

        size = int(exchange_position.get("size") or 0)

        # Fetch only the exact exit orders saved by this strategy.
        stop_order = authenticated_api("GET", f"/v2/orders/{stop_id}")
        target_order = authenticated_api("GET", f"/v2/orders/{target_id}")

        if not isinstance(stop_order, dict) or not isinstance(target_order, dict):
            self.app.update(trading_enabled=False)
            raise RuntimeError(
                "Could not verify both saved exit orders. "
                "Trading halted for manual verification."
            )

        stop_state = stop_order.get("state")
        target_state = target_order.get("state")
        active_states = ("open", "pending")
        terminal_states = ("closed", "cancelled", "canceled", "rejected")

        if size > 0:
            if (
                stop_state not in active_states
                or target_state not in active_states
            ):
                self.app.update(trading_enabled=False)
                raise RuntimeError(
                    "Exchange position is still OPEN, but one or both "
                    "protective orders are not confirmed active. "
                    "Trading disabled. Check Delta immediately."
                )

            print("[RECOVERY] Live position confirmed on Delta.")
            print("[RECOVERY] Stop order:", stop_id, stop_state)
            print("[RECOVERY] Target order:", target_id, target_state)
            print(
                "[RECOVERY] Resuming monitoring. "
                "No new entry will be placed."
            )
            return

        if size == 0:
            # Position is flat. Cancel only this strategy's remaining active legs.
            for order_id, order_state in (
                (stop_id, stop_state),
                (target_id, target_state),
            ):
                if order_state in active_states:
                    self.cancel_own_order(order_id)

            # Re-fetch both orders; a cancel request alone is not confirmation.
            stop_check = authenticated_api(
                "GET", f"/v2/orders/{stop_id}"
            )
            target_check = authenticated_api(
                "GET", f"/v2/orders/{target_id}"
            )

            if (
                not isinstance(stop_check, dict)
                or not isinstance(target_check, dict)
            ):
                self.app.update(trading_enabled=False)
                raise RuntimeError(
                    "Could not verify exit orders after cancellation. "
                    "Trading halted for manual verification."
                )

            stop_final = stop_check.get("state")
            target_final = target_check.get("state")

            if (
                stop_final not in terminal_states
                or target_final not in terminal_states
            ):
                self.app.update(trading_enabled=False)
                raise RuntimeError(
                    "Delta reports the position is flat, but both exit "
                    "orders are not confirmed inactive. Trading disabled. "
                    "Verify these order IDs manually on Delta."
                )

            if stop_final == "closed":
                reason = "stop_loss"
            elif target_final == "closed":
                reason = "target"
            else:
                reason = "exchange_position_flat"

            print("[RECOVERY] Delta confirms the position is flat.")
            print("[RECOVERY] Both strategy exit orders are inactive.")

            self.finish_live_trade(
                reason,
                stop_check,
                target_check,
                allow_new_entry=allow_new_entry,
            )
            return

        self.app.update(trading_enabled=False)
        raise RuntimeError(
            f"Unexpected exchange position size: {size}. "
            "Trading disabled for manual verification."
        )

    def send_subscribe(self,ws, channels):
        ws.send(json.dumps({
            "type": "subscribe",
            "payload": {"channels": channels},
        }))

    @staticmethod
    def send_unsubscribe_option(ws, symbol):
        try:
            ws.send(json.dumps({
                "type": "unsubscribe",
                "payload": {
                    "channels": [
                        {"name": "ob_l1", "symbols": [symbol]},
                        {"name": "trades", "symbols": [symbol]},
                    ]
                },
            }))
        except Exception as exc:
            print("[WS] Could not unsubscribe old symbol:", exc)

    def subscribe_option(self, ws):
        symbol = self.app.get("selected_symbol")
        if not symbol:
            return

        self.send_subscribe(ws, [
            {"name": "ob_l1", "symbols": [symbol]},
            {"name": "trades", "symbols": [symbol]},
        ])
        print("[WS] Subscribed to PUT:", symbol)

    def on_open(self, ws):
        self.ws = ws
        print("[WS] Connected to Delta public market feed.")

        self.send_subscribe(ws, [
            {"name": "ticker", "symbols": [BTC_SYMBOL]},
        ])
        self.subscribe_option(ws)

    # --------------------------------------------------------
    # WEBSOCKET MESSAGE HANDLER
    # --------------------------------------------------------

    def on_message(self, ws, message):
        try:
            data = json.loads(message)
            message_type = data.get("type")
            symbol = data.get("sy")

            if message_type == "ticker" and symbol == BTC_SYMBOL:
                raw_price = data.get("sp")
                if raw_price is None:
                    return

                self.btc_spot = float(raw_price)
                self.app.update(btc_spot=self.btc_spot)

                # Update the live BTC 5-minute feed.
                # This does NOT change the fixed startup reference LOW.
                if self.btc_reference_feed:
                    self.btc_reference_feed.on_tick(
                        self.btc_spot,
                        data.get("ts")
                    )

                self.try_entry()
                return

            selected_symbol = self.app.get("selected_symbol")
            active_symbol = (
                self.position.get("symbol") if self.position else None
            )

            if symbol not in (selected_symbol, active_symbol):
                return

            if message_type == "ob_l1":
                bid = data.get("bp")
                ask = data.get("ap")
                if bid is None or ask is None:
                    return

                bid = float(bid)
                ask = float(ask)
                if bid <= 0 or ask <= 0 or ask < bid:
                    return

                self.quotes[symbol] = {
                    "bid": bid,
                    "ask": ask,
                    "time": time.time(),
                }

                self.try_entry()
                return

            if message_type == "trades":
                raw_price = data.get("p")
                if raw_price is None:
                    return

                price = float(raw_price)
                trade_time = data.get("t")

                if symbol == selected_symbol and self.option_feed:
                    self.option_feed.on_tick(price, trade_time)

        except Exception as exc:
            print("[WS MESSAGE ERROR]", exc)

    # --------------------------------------------------------
    # CANDLE CLOSE CALLBACKS
    # --------------------------------------------------------

    def on_btc_5m_close(self, candle):
        close_time = candle["time"] + 300
        print(
            f"[BTC 5M CLOSED] {ist_text(close_time)} "
            f"| O={candle['open']:.2f} "
            f"H={candle['high']:.2f} "
            f"L={candle['low']:.2f} "
            f"C={candle['close']:.2f} "
            f"| Fixed startup LOW={self.app.get('reference_low'):.2f}"
        )

        if (
            REFRESH_CONTRACT_EVERY_BTC_5M_CLOSE
            and not self.position
        ):
            threading.Thread(
                target=self.refresh_option_contract,
                kwargs={"initial": False},
                daemon=True,
            ).start()

    def on_option_1m_close(self, candle):
        if not self.option_feed:
            return

        candles = self.option_feed.get_candles()
        rsi = calculate_rsi(candles)
        close_time = candle["time"] + OPTION_CANDLE_SECONDS
        symbol = self.option_feed.symbol

        self.app.update(
            option_rsi=rsi,
            last_option_candle_close={
                "time": close_time,
                "close": float(candle["close"]),
                "symbol": symbol,
            },
        )

        print(
            f"[PUT 1M CLOSED] {ist_text(close_time)} "
            f"| {symbol} "
            f"| Close={float(candle['close']):.4f} "
            f"| RSI(14)={rsi if rsi is not None else 'NOT READY'}"
        )

        self.try_entry()

    # ========================================================
    # ENTRY CONDITIONS — CUSTOMIZE YOUR STRATEGY HERE
    # ========================================================
    #
    # CURRENT RULES (BOTH MUST PASS):
    # 1) Completed PUT 1-minute RSI(14) is STRICTLY greater than 5.
    # 2) Live BTC spot is STRICTLY below the LOW of the latest completed
    #    BTC 5-minute candle captured at startup. That reference LOW stays
    #    fixed until the program is restarted.
    #
    # To change your strategy, edit the two clearly marked condition blocks
    # below. Keep the return format: (passed: bool, rsi: float|None, reason: str).
    # ========================================================

    def entry_conditions(self):
        candles = self.option_feed.get_candles() if self.option_feed else []
        rsi = calculate_rsi(candles)

        if rsi is None:
            return False, rsi, "Waiting for completed PUT RSI data."

        # ----------------------------------------------------
        # ENTRY RULE 1 — PUT OPTION RSI
        # EDIT THIS BLOCK to change the PUT RSI entry condition.
        # Current rule: completed 1-minute PUT RSI(14) > RSI_ENTRY_LEVEL.
        # ----------------------------------------------------
        if rsi <= RSI_ENTRY_LEVEL:
            return False, rsi, (
                f"PUT RSI={rsi:.2f} is not above {RSI_ENTRY_LEVEL}"
            )

        # ----------------------------------------------------
        # ENTRY RULE 2 — BTC SPOT BREAKDOWN
        # EDIT THIS BLOCK to change the BTC spot/reference condition.
        # Current rule: live BTC spot < fixed startup BTC 5-minute LOW.
        # ----------------------------------------------------
        reference_low = self.app.get("reference_low")
        btc_spot = self.btc_spot

        if reference_low is None or btc_spot is None:
            return False, rsi, "Waiting for BTC spot/reference LOW."

        # This line when active then keep trading till BTC spot is below initial reference's low.Which recorded at start of the code.
        # btc_condition = btc_spot < float(reference_low)
        btc_condition = True

        reason = (
            f"PUT RSI(14)={rsi:.2f} > {RSI_ENTRY_LEVEL}: TRUE\n"
            f"BTC Spot={btc_spot:.2f}\n"
            f"Fixed BTC 5M LOW={reference_low:.2f}\n"
            f"BTC below reference LOW: {btc_condition}"
        )

        return btc_condition, rsi, reason

    def try_entry(self):
        with self.trade_lock:
            if self.position:
                return

            if not self.app.get("trading_enabled"):
                return

            if self.refresh_in_progress:
                return

            selected = self.selected_contract
            symbol = self.app.get("selected_symbol")
            product_id = self.app.get("selected_product_id")

            if not selected or not symbol or not product_id:
                return

            passed, rsi, reason = self.entry_conditions()

            # RSI must pass before printing the BTC comparison.
            if rsi is None or rsi <= RSI_ENTRY_LEVEL:
                return

            # Print the entry check at most once every 5 seconds.
            now = time.monotonic()
            if now - self.last_entry_signal_log >= 5:
                print("\n========== ENTRY SIGNAL CHECKED ==========")
                print(f"Entry check time: {datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S IST')}")
                print(reason)
                if passed:
                    print("ENTRY SIGNAL: PASSED")
                else:
                    print("ENTRY SIGNAL: WAITING FOR BTC BREAKDOWN")
                print("===========================================\n")
                self.last_entry_signal_log = now

            if not passed:
                return

            quote = self.quotes.get(symbol)
            if not quote:
                print("[ENTRY WAIT] Conditions passed, waiting for PUT ask quote.")
                return

            if time.time() - quote["time"] > MAX_QUOTE_AGE_SECONDS:
                print("[ENTRY WAIT] PUT quote is stale.")
                return

            print("\n========== LIVE ENTRY CONDITIONS PASSED ==========")
            print(reason)
            print("Symbol:", symbol)
            print("Ask:", quote["ask"])
            print("Quantity (lots):", QUANTITY_LOTS)
            print("Submitting LIVE market BUY.")
            print("==================================================")

            # Live-only: no simulated order or paper-trading branch exists.
            self.open_live_position(selected, quote["ask"], rsi)

    # --------------------------------------------------------
    # LIVE ENTRY — UNIQUE ORDER ID FOR THIS STRATEGY
    # --------------------------------------------------------

    def open_live_position(self, contract, ask, rsi):
        if not settings.LIVE_TRADING:
            raise RuntimeError("LIVE_TRADING is not true. Live entry blocked.")

        product_id = int(contract["product_id"])
        symbol = contract["symbol"]

        existing = authenticated_api(
            "GET", "/v2/positions",
            params={"product_id": product_id},
        )

        if isinstance(existing, list):
            existing = existing[0] if existing else {}

        if int((existing or {}).get("size") or 0) != 0:
            print("[ENTRY BLOCKED] Position already exists on this contract.")
            return

        client_order_id = f"bmp{int(time.time() * 1000)}"

        # Same market-entry payload as the working strategy.
        entry_result = authenticated_api(
            "POST",
            "/v2/orders",
            payload={
                "product_id": product_id,
                "size": QUANTITY_LOTS,
                "side": "buy",
                "order_type": "market_order",
                "time_in_force": "gtc",
                "reduce_only": False,
                "client_order_id": client_order_id,
            },
        )

        if not isinstance(entry_result, dict) or not entry_result.get("id"):
            raise RuntimeError(f"Entry order not confirmed: {entry_result}")

        entry_order_id = int(entry_result["id"])
        position_data = None

        # Confirm actual exchange fill.
        for _ in range(20):
            time.sleep(0.4)
            position_data = authenticated_api(
                "GET", "/v2/positions",
                params={"product_id": product_id},
            )

            if isinstance(position_data, list):
                position_data = position_data[0] if position_data else {}

            if int((position_data or {}).get("size") or 0) > 0:
                break

        if not position_data or int(position_data.get("size") or 0) <= 0:
            raise RuntimeError(
                f"BUY fill not confirmed. Entry order ID: {entry_order_id}"
            )

        quantity = abs(int(position_data["size"]))
        entry_price = Decimal(str(position_data["entry_price"]))

        sl = entry_price - STOP_LOSS_POINTS
        target = entry_price + TARGET_POINTS

        self.position = {
            "symbol": symbol,
            "product_id": product_id,
            "strike_price": float(contract.get("strike_price") or 0),
            "expiry": str(self.expiry),
            "quantity": quantity,
            "entry_price": str(entry_price),
            "stop_price": str(sl),
            "target_price": str(target),
            "entry_order_id": entry_order_id,
            "entry_client_order_id": client_order_id,
            "bracket_accepted": False,
            "entry_time_utc": datetime.now(timezone.utc).isoformat(),
            "entry_rsi": float(rsi),
        }

        self.app.update(position=self.position)
        self.save_state()

        # ONE native exchange bracket: SL + target together.
        # Calculate limit prices 0.1 below each trigger price.
        
        sl_limit = sl - BRACKET_LIMIT_GAP
        target_limit = target - BRACKET_LIMIT_GAP
        
        # ONE native exchange bracket: SL + target together.
        bracket = {
            "product_id": product_id,
            "product_symbol": symbol,

            "stop_loss_order": {
                "order_type": "limit_order",
                "stop_price": format(sl.normalize(), "f"),
                "limit_price": format(sl_limit.normalize(), "f"),
            },

            "take_profit_order": {
                "order_type": "limit_order",
                "stop_price": format(target.normalize(), "f"),
                "limit_price": format(target_limit.normalize(), "f"),
            },

            "bracket_stop_trigger_method": "last_traded_price",
        }

        try:
            bracket_result = authenticated_api(
                "POST",
                "/v2/orders/bracket",
                payload=bracket,
            )

            # PRINT EXCHANGE BRACKET DETAILS
            print("\n========== EXCHANGE BRACKET ORDERS ==========")

            for label, key in [
                ("STOP LOSS", "stop_loss_order"),
                ("TAKE PROFIT", "take_profit_order"),
            ]:
                order = (bracket_result or {}).get(key, {})

                print(f"\n--- {label} ---")
                print(f"Order ID       : {order.get('id')}")
                print(f"Symbol         : {order.get('product_symbol')}")
                print(f"Order Type     : {order.get('order_type')}")
                print(f"Side           : {order.get('side')}")
                print(f"Stop Price     : {order.get('stop_price')}")
                print(f"Quantity       : {order.get('size')}")
                print(f"Reduce Only    : {order.get('reduce_only')}")
                print(f"Trigger Method : {order.get('stop_trigger_method')}")
                print(f"State          : {order.get('state')}")

            print("\n=============================================")

            stop_order_id = (
                (bracket_result or {})
                .get("stop_loss_order", {})
                .get("id")
            )
            target_order_id = (
                (bracket_result or {})
                .get("take_profit_order", {})
                .get("id")
            )

            if not stop_order_id or not target_order_id:
                self.app.update(trading_enabled=False)
                self.position["bracket_accepted"] = True
                self.save_state()
                raise RuntimeError(
                    "Bracket response did not contain both exit order IDs. "
                    "Trading disabled. Verify the live position and bracket "
                    "orders directly on Delta before proceeding."
                )

            self.position["stop_order_id"] = int(stop_order_id)
            self.position["target_order_id"] = int(target_order_id)
            self.position["bracket_accepted"] = True
            self.save_state()

            print("\n[LIVE ENTRY + BRACKET CONFIRMED]")
            print("Symbol:", symbol)
            print("Entry order ID:", entry_order_id)
            print("Entry price:", entry_price)
            print("Stop Loss:", sl)
            print("Target:", target)
            print("Exchange bracket response:", bracket_result)
            print("========================================\n")

        except Exception as exc:
            print("[CRITICAL] Exchange bracket placement failed:", exc)
            print("[CRITICAL] Attempting emergency reduce-only exit.")
            self.emergency_exit()
            raise

    

    def emergency_exit(self):
        if not self.position:
            return

        position = self.position

        try:
            exchange_position = authenticated_api(
                "GET",
                "/v2/positions",
                params={"product_id": int(position["product_id"])},
            )

            if isinstance(exchange_position, list):
                exchange_position = (
                    exchange_position[0] if exchange_position else {}
                )

            size = int((exchange_position or {}).get("size") or 0)

            if size == 0:
                print("[EMERGENCY EXIT] Exchange already confirms position is flat.")
                return

            if size < 0:
                raise RuntimeError(
                    "Unexpected short position. Refusing automatic emergency sell."
                )

            result = authenticated_api(
                "POST",
                "/v2/orders",
                payload={
                    "product_id": int(position["product_id"]),
                    "size": size,
                    "side": "sell",
                    "order_type": "market_order",
                    "reduce_only": True,
                    "client_order_id": f"bmpem{int(time.time() * 1000)}",
                },
            )

            print("[EMERGENCY EXIT] Reduce-only order response:", result)

        except Exception as exc:
            self.app.update(trading_enabled=False)
            print("[CRITICAL] Emergency exit failed:", exc)
            print("[CRITICAL] Check the Delta Exchange position immediately.")
            raise

    # --------------------------------------------------------
    # LIVE POSITION MONITOR — POLL ONLY THIS STRATEGY'S ORDER IDS
    # --------------------------------------------------------

    def monitor_live_position(self):
        if not self.position:
            return

        if time.time() - self.last_position_poll < POSITION_CHECK_SECONDS:
            return

        self.last_position_poll = time.time()

        try:
            result = authenticated_api(
                "GET",
                "/v2/positions",
                params={"product_id": int(self.position["product_id"])},
            )

            if isinstance(result, list):
                result = result[0] if result else {}

            size = int((result or {}).get("size") or 0)

            if size == 0:
                self.reconcile_saved_position(allow_new_entry=True)

        except Exception as exc:
            print("[POSITION MONITOR ERROR]", exc)

    def cancel_own_order(self, order_id):
        if not order_id:
            return

        try:
            authenticated_api(
                "DELETE",
                f"/v2/orders/{order_id}",
            )
        except Exception as exc:
            print(f"[ORDER CANCEL WARNING] Own order {order_id}: {exc}")

    def finish_live_trade(
        self,
        reason,
        stop_order=None,
        target_order=None,
        allow_new_entry=True,
    ):
        if not self.position:
            return

        closed = dict(self.position)

        self.trade_history.append({
            "entry_order_id": closed.get("entry_order_id"),
            "symbol": closed.get("symbol"),
            "product_id": closed.get("product_id"),
            "entry_price": closed.get("entry_price"),
            "exit_price": None,
            "exit_reason": reason,
            "entry_time_utc": closed.get("entry_time_utc"),
            "exit_time_utc": datetime.now(timezone.utc).isoformat(),
        })

        self.position = None
        self.app.update(position=None)
        self.save_state()

        print(
            "\n[LIVE POSITION CLOSED]",
            "| Reason:", reason,
            "| Symbol:", closed.get("symbol"),
            "| Entry:", closed.get("entry_price"),
        )

        if allow_new_entry:
            try:
                self.refresh_option_contract()
            except Exception as exc:
                print("[CONTRACT REFRESH AFTER EXIT]", exc)

            self.try_entry()

    # --------------------------------------------------------
    # MANUAL ON / OFF CONTROLS
    # --------------------------------------------------------

    def print_status(self):
        snapshot = self.app.snapshot()

        print("\n========== STRATEGY STATUS ==========")
        print("Manual trading:", "ON" if snapshot["trading_enabled"] else "OFF")
        print("BTC spot:", snapshot["btc_spot"])
        print("Fixed BTC reference LOW:", snapshot["reference_low"])
        print("Selected PUT:", snapshot["selected_symbol"])
        print("Expiry:", snapshot["expiry"])
        print("RSI(14):", snapshot["option_rsi"])
        print("Position open:", bool(self.position))

        if self.position:
            print("Entry order ID:", self.position.get("entry_order_id"))
            print("Entry price:", self.position.get("entry_price"))
            print("Stop Loss:", self.position.get("stop_price"))
            print("Target:", self.position.get("target_price"))
            print(
                "Exchange bracket accepted:",
                self.position.get("bracket_accepted", False)
            )

        print("=====================================\n")

    def command_loop(self):
        print(
            "[CONTROL] Type ON to allow entries, OFF to pause new entries, "
            "STATUS to inspect, QUIT to stop when flat."
        )

        while not self.stop_event.is_set():
            try:
                command = input("PART-A CONTROL> ").strip().upper()
            except EOFError:
                return
            except Exception:
                return

            if command == "ON":
                self.app.update(trading_enabled=True)
                print("[CONTROL] New entries enabled.")
                self.try_entry()

            elif command == "OFF":
                self.app.update(trading_enabled=False)
                print(
                    "[CONTROL] New entries disabled. "
                    "Any open position will still be monitored."
                )

            elif command == "STATUS":
                self.print_status()

            elif command == "QUIT":
                if self.position:
                    print(
                        "[CONTROL] Position is open. Use OFF to pause entries; "
                        "do not quit until this strategy is flat."
                    )
                else:
                    self.stop_event.set()
                    if self.ws:
                        self.ws.close()
                    print("[CONTROL] Strategy stopping.")
                    return

            elif command:
                print("Commands: ON, OFF, STATUS, QUIT")

    # --------------------------------------------------------
    # STARTUP / MAIN RUN LOOP
    # --------------------------------------------------------

    def print_startup_summary(self):
        print("\n############################################")
        print(STRATEGY_NAME)
        print("BTC reference: fixed startup 5m candle LOW")
        print(f"PUT RSI: {OPTION_TIMEFRAME} RSI({RSI_PERIOD}) > {RSI_ENTRY_LEVEL}")
        print(f"Strike selection: {ITM_POINTS} points ITM")
        print("Expiry: tomorrow; otherwise next available expiry")
        print(f"Stop loss: {STOP_LOSS_POINTS} premium points")
        print(f"Target: {TARGET_POINTS} premium points")
        print("Quantity:", QUANTITY_LOTS, "lot(s)")
        print("Manual trading:", "ON" if self.app.get("trading_enabled") else "OFF")
        print("Execution mode: LIVE ONLY")
        print("############################################\n")

    def monitor_loop(self):
        while not self.stop_event.is_set():
            if self.position:
                self.monitor_live_position()
            time.sleep(0.5)

    def on_error(self, ws, error):
        print("[WS ERROR]", error)

    def on_close(self, ws, status_code, message):
        print("[WS CLOSED]", status_code, message)

    def run(self):
        threading.Thread(
            target=self.command_loop,
            daemon=True,
        ).start()

        threading.Thread(
            target=self.monitor_loop,
            daemon=True,
        ).start()

        while not self.stop_event.is_set():
            print("[WS] Connecting to Delta public feed...")

            ws_app = websocket.WebSocketApp(
                WEBSOCKET_URL,
                on_open=self.on_open,
                on_message=self.on_message,
                on_error=self.on_error,
                on_close=self.on_close,
            )
            self.ws = ws_app

            try:
                ws_app.run_forever(
                    ping_interval=30,
                    ping_timeout=10,
                )
            except Exception as exc:
                print("[WS CONNECTION ERROR]", exc)

            if not self.stop_event.is_set():
                print("[WS] Reconnecting in 5 seconds...")
                time.sleep(5)


# ============================================================
# MAIN — THIS MAKES THE FILE RUN FROM VS CODE'S RUN BUTTON
# ============================================================

def main():
    if LIVE_TRADING_REQUIRED and not settings.LIVE_TRADING:
        raise RuntimeError(
            "LIVE_TRADING is not true. Live mode is blocked. "
            "Set LIVE_TRADING=true only after reviewing the strategy and "
            "confirming the exchange account, position and risk settings."
        )

    if not settings.DELTA_API_KEY or not settings.DELTA_API_SECRET:
        raise RuntimeError(
            "Delta API credentials are missing. Check "
            "Delta_Exchange/credentials.crs without sharing its contents."
        )

    print("[LIVE MODE] Authorization is enabled.")
    print("[SAFETY] New entries start OFF. Type ON only when ready.")

    strategy = BTCManualPutStrategy()
    strategy.run()


if __name__ == "__main__":
    main()
    
    
    
    
    
    
    
    
    
    
    
    
#     """
# BTC PUT Buy — Manually ON/OFF
# Standalone Delta Exchange India strategy.

# Run this file directly from VS Code's "Run Python File" button.
# The strategy uses the project's existing Delta_Exchange modules.

# LIVE-TRADING-ONLY VERSION:
# - This file contains no paper-trading or dry-run execution path.
# - Live order submission requires LIVE_TRADING=true in the project config.
# - New entries start DISABLED. Type ON in the terminal to permit new entries.
# - Type OFF to pause new entries, STATUS to inspect, QUIT to stop when flat.
# - Review the exchange order and risk logic before authorizing real funds.
# """

# import os
# import sys
# import json
# import time
# import math
# import threading
# from collections import deque
# from datetime import datetime, timezone
# from decimal import Decimal
# from zoneinfo import ZoneInfo

# import websocket
# from decimal import Decimal

# # ============================================================
# # PROJECT PATHS
# # ============================================================

# BASE_DIR = os.path.dirname(os.path.abspath(__file__))
# os.chdir(BASE_DIR)
# sys.path.insert(0, os.path.join(BASE_DIR, "Delta_Exchange"))

# from client import DeltaClient
# from config import settings
# from expiry_selector import get_available_expiries, select_expiry_date
# from options_chain import refresh_selected_contracts


# # ============================================================
# # STRATEGY SETTINGS — EDIT THESE VALUES WHEN REQUIRED
# # ============================================================

# STRATEGY_NAME = "BTC PUT Buy — Manually ON/OFF"

# BTC_SYMBOL = "BTCUSD"
# WEBSOCKET_URL = "wss://public-socket.india.delta.exchange"

# QUANTITY_LOTS = 1                 # Change this to the desired lot quantity.
# ITM_POINTS = 300                  # PUT strike is approximately 300 BTC points ITM.
# EXPIRY_DAYS_FORWARD = 1           # Prefer tomorrow; helper selects next available expiry.
# RSI_PERIOD = 14                   # Standard RSI period.
# RSI_ENTRY_LEVEL = 5.0              # Enter when completed 1m PUT RSI is strictly above 5.
# OPTION_TIMEFRAME = "1m"
# OPTION_CANDLE_SECONDS = 60

# STOP_LOSS_POINTS = Decimal("200")  # Premium points below entry.
# TARGET_POINTS = Decimal("600")     # Premium points above entry.
# BRACKET_LIMIT_GAP = Decimal("0.1")

# MAX_QUOTE_AGE_SECONDS = 8
# HISTORY_CANDLES = 250
# POSITION_CHECK_SECONDS = 2

# MANUAL_TRADING_ON_AT_START = False  # Type ON after checking status to permit new live entries.
# LIVE_TRADING_REQUIRED = True

# DATA_DIR = os.path.join(BASE_DIR, "data")
# STATE_FILE = os.path.join(DATA_DIR, "btc_put_manual_state.json")

# IST = ZoneInfo("Asia/Kolkata")

# # Refresh the 300-point ITM contract after each completed BTC 5m candle,
# # but never change the contract while this strategy has an open position.
# REFRESH_CONTRACT_EVERY_BTC_5M_CLOSE = True


# # ============================================================
# # DELTA API HELPERS
# # ============================================================

# client = DeltaClient()


# def api_request(method, path, params=None, payload=None, authenticated=True):
#     """Call Delta API and return its result field."""
#     method = method.upper()

#     response = client.request(
#         method=method,
#         path=path,
#         params=params,
#         payload=payload,
#         authenticated=authenticated,
#     )

#     if not isinstance(response, dict) or not response.get("success"):
#         raise RuntimeError(f"Delta API error on {method} {path}: {response}")

#     return response.get("result")


# def public_api(path, params=None):
#     return api_request(
#         "GET", path, params=params, authenticated=False
#     ) or []


# def authenticated_api(method, path, params=None, payload=None):
#     return api_request(
#         method, path, params=params, payload=payload, authenticated=True
#     )


# def normalize_timestamp(value):
#     value = float(value)
#     if value > 10**14:
#         value /= 1_000_000
#     elif value > 10**12:
#         value /= 1_000
#     return value


# def ist_text(timestamp):
#     return datetime.fromtimestamp(
#         float(timestamp), timezone.utc
#     ).astimezone(IST).strftime("%Y-%m-%d %H:%M:%S IST")


# # ============================================================
# # RSI(14) — WILDER'S STANDARD RSI
# # ============================================================

# def calculate_rsi(candles, period=RSI_PERIOD):
#     """
#     Calculate RSI from completed candle closes.
#     Returns None until enough completed candles are available.
#     """
#     closes = [float(item["close"]) for item in candles]

#     if len(closes) < period + 1:
#         return None

#     changes = [
#         closes[index] - closes[index - 1]
#         for index in range(1, len(closes))
#     ]

#     gains = [max(change, 0.0) for change in changes]
#     losses = [max(-change, 0.0) for change in changes]

#     average_gain = sum(gains[:period]) / period
#     average_loss = sum(losses[:period]) / period

#     for index in range(period, len(gains)):
#         average_gain = (
#             (average_gain * (period - 1)) + gains[index]
#         ) / period
#         average_loss = (
#             (average_loss * (period - 1)) + losses[index]
#         ) / period

#     if average_loss == 0:
#         return 100.0 if average_gain > 0 else 50.0

#     relative_strength = average_gain / average_loss
#     return 100.0 - (100.0 / (1.0 + relative_strength))


# # ============================================================
# # CANDLE FEED — HISTORICAL + LIVE TRADE-BUILT CANDLES
# # ============================================================

# class CandleFeed:
#     def __init__(self, symbol, timeframe, seconds, history_count=HISTORY_CANDLES):
#         self.symbol = symbol
#         self.timeframe = timeframe
#         self.seconds = seconds
#         self.candles = deque(maxlen=1500)
#         self.active = None
#         self.callback = None
#         self.lock = threading.RLock()
#         self.load_history(history_count)

#     def load_history(self, count):
#         now = time.time()
#         start = int(now - self.seconds * (count + 3))

#         rows = public_api(
#             "/v2/history/candles",
#             {
#                 "resolution": self.timeframe,
#                 "symbol": self.symbol,
#                 "start": start,
#                 "end": int(now),
#             },
#         )

#         completed = []
#         for row in rows:
#             raw_time = row.get("time", row.get("timestamp"))
#             if raw_time is None:
#                 continue

#             candle_start = int(normalize_timestamp(raw_time))
#             if candle_start + self.seconds > now:
#                 continue

#             completed.append({
#                 "time": candle_start,
#                 "open": float(row["open"]),
#                 "high": float(row["high"]),
#                 "low": float(row["low"]),
#                 "close": float(row["close"]),
#                 "volume": float(row.get("volume", 0) or 0),
#             })

#         completed.sort(key=lambda candle: candle["time"])

#         with self.lock:
#             self.candles.clear()
#             self.candles.extend(completed[-count:])

#         print(
#             f"[HISTORY] {self.symbol} {self.timeframe}: "
#             f"{len(self.candles)} completed candles loaded."
#         )

#     def get_candles(self):
#         with self.lock:
#             return list(self.candles)

#     def on_tick(self, price, timestamp=None):
#         price = float(price)
#         if not math.isfinite(price) or price <= 0:
#             return

#         timestamp = normalize_timestamp(
#             timestamp if timestamp is not None else time.time()
#         )
#         candle_start = (
#             int(timestamp) // self.seconds
#         ) * self.seconds

#         completed = None

#         with self.lock:
#             if self.active is None:
#                 self.active = {
#                     "time": candle_start,
#                     "open": price,
#                     "high": price,
#                     "low": price,
#                     "close": price,
#                     "volume": 0.0,
#                 }
#                 return

#             if candle_start < self.active["time"]:
#                 return

#             if candle_start == self.active["time"]:
#                 self.active["high"] = max(self.active["high"], price)
#                 self.active["low"] = min(self.active["low"], price)
#                 self.active["close"] = price
#                 return

#             completed = self.active.copy()
#             self.candles.append(completed)

#             self.active = {
#                 "time": candle_start,
#                 "open": price,
#                 "high": price,
#                 "low": price,
#                 "close": price,
#                 "volume": 0.0,
#             }

#         close_timestamp = completed["time"] + self.seconds
#         print(
#             f"[CANDLE CLOSED] {self.symbol} {self.timeframe} "
#             f"| Close time={ist_text(close_timestamp)} "
#             f"| O={completed['open']:.2f} "
#             f"H={completed['high']:.2f} "
#             f"L={completed['low']:.2f} "
#             f"C={completed['close']:.2f}"
#         )

#         if self.callback:
#             self.callback(completed)


# # ============================================================
# # APP STATE — CENTRAL PLACE FOR REAL-TIME SYMBOL / POSITION DATA
# # ============================================================

# class AppState:
#     def __init__(self):
#         self.lock = threading.RLock()
#         self.values = {
#             "trading_enabled": MANUAL_TRADING_ON_AT_START,
#             "btc_spot": None,
#             "reference_candle": None,
#             "reference_low": None,
#             "expiry": None,
#             "selected_symbol": None,
#             "selected_product_id": None,
#             "selected_strike": None,
#             "option_rsi": None,
#             "position": None,
#             "last_option_candle_close": None,
#         }

#     def update(self, **kwargs):
#         with self.lock:
#             self.values.update(kwargs)

#     def get(self, key, default=None):
#         with self.lock:
#             return self.values.get(key, default)

#     def snapshot(self):
#         with self.lock:
#             return dict(self.values)


# # ============================================================
# # DEDICATED OPTION-CHAIN FETCHING / EXPIRY / STRIKE SELECTION
# # ============================================================

# def choose_next_expiry():
#     """
#     First preference is tomorrow's expiry.
#     If no expiry exists tomorrow, select the next available expiry
#     on or after tomorrow using the project's expiry selector.
#     """
#     available_expiries = get_available_expiries()
#     if not available_expiries:
#         raise RuntimeError("Delta returned no available option expiries.")

#     expiry = select_expiry_date(
#         available_expiries,
#         days_forward=EXPIRY_DAYS_FORWARD,
#     )

#     if not expiry:
#         raise RuntimeError(
#             "No expiry found for tomorrow or a later available date."
#         )

#     return expiry


# def fetch_selected_put():
#     """
#     Fetch the option chain and select the PUT approximately
#     300 BTC spot points ITM (PUT strike above BTC spot).
#     """
#     expiry = choose_next_expiry()

#     selected_contracts = refresh_selected_contracts(
#         expiry,
#         itm_points=ITM_POINTS,
#     )

#     contract = (selected_contracts or {}).get("put")
#     if not contract:
#         raise RuntimeError(
#             f"No suitable 300-point ITM PUT returned for expiry {expiry}."
#         )

#     required = ("symbol", "product_id")
#     for field in required:
#         if contract.get(field) is None:
#             raise RuntimeError(
#                 f"Selected PUT is missing required field: {field}"
#             )

#     contract = dict(contract)
#     contract["product_id"] = int(contract["product_id"])
#     contract["strike_price"] = float(
#         contract.get("strike_price") or contract.get("strike") or 0
#     )

#     return expiry, contract


# # ============================================================
# # MAIN STRATEGY
# # ============================================================

# class BTCManualPutStrategy:
#     def __init__(self):
#         os.makedirs(DATA_DIR, exist_ok=True)

#         self.app = AppState()
#         self.trade_lock = threading.RLock()
#         self.stop_event = threading.Event()

#         self.ws = None
#         self.position = None
#         self.trade_history = []

#         self.btc_spot = None
#         self.btc_reference_feed = None
#         self.option_feed = None

#         self.selected_contract = None
#         self.expiry = None
#         self.quotes = {}

#         self.last_position_poll = 0.0
#         self.last_refresh_day = None
#         self.refresh_in_progress = False
#         self.last_entry_signal_log = 0.0

#         self.load_state()

#         # The reference candle is captured once at startup and remains fixed.
#         self.capture_btc_reference_candle()

#         if self.position:
#             self.restore_locked_contract()
#             self.reconcile_saved_position()
#         else:
#             self.refresh_option_contract(initial=True)

#         self.print_startup_summary()

#     # --------------------------------------------------------
#     # STATE FILE — ONLY THIS STRATEGY'S OWN ORDER IDS
#     # --------------------------------------------------------

#     def save_state(self):
#         state = {
#             "strategy": STRATEGY_NAME,
#             "active_position": self.position,
#             "trade_history": self.trade_history[-200:],
#             "updated_at_utc": datetime.now(timezone.utc).isoformat(),
#         }

#         temporary = STATE_FILE + ".tmp"
#         with open(temporary, "w", encoding="utf-8") as file:
#             json.dump(state, file, indent=2)
#             file.flush()
#             os.fsync(file.fileno())

#         os.replace(temporary, STATE_FILE)

    
# def load_state(self):
#     self.position = None

#     if not os.path.exists(STATE_FILE):
#         print("[STATE] No previous state file found.")
#         return

#     with open(STATE_FILE, "r", encoding="utf-8") as file:
#         state = json.load(file)

#     if state.get("strategy") != STRATEGY_NAME:
#         raise RuntimeError("State file belongs to a different strategy.")

#     self.trade_history = state.get("trade_history", [])

#     saved_position = state.get("active_position")

#     if saved_position and not saved_position.get("simulated", False):
#         self.position = saved_position
#         print(
#             "[RECOVERY] Previous live position found:",
#             saved_position.get("symbol"),
#         )
#         print(
#             "[RECOVERY] Position will be checked against Delta "
#             "before the strategy proceeds."
#         )
#         return

#     if saved_position:
#         print("[STATE] Previous simulated position ignored.")
#     else:
#         print("[STATE] No previous-session active position.")


#     # --------------------------------------------------------
#     # BTC REFERENCE CANDLE — CAPTURED ONCE AT STARTUP
#     # --------------------------------------------------------

#     def capture_btc_reference_candle(self):
#         feed = CandleFeed(
#             BTC_SYMBOL,
#             "5m",
#             300,
#             history_count=10,
#         )
#         candles = feed.get_candles()

#         if not candles:
#             raise RuntimeError("No completed BTC 5-minute candle was returned.")

#         reference = candles[-1].copy()
#         close_timestamp = reference["time"] + 300

#         self.btc_reference_feed = feed
#         self.app.update(
#             reference_candle=reference,
#             reference_low=float(reference["low"]),
#         )

#         print("\n========== FIXED BTC REFERENCE CANDLE ==========")
#         print("Symbol:", BTC_SYMBOL)
#         print("Close time:", ist_text(close_timestamp))
#         print(f"Open : {reference['open']:.2f}")
#         print(f"High : {reference['high']:.2f}")
#         print(f"Low  : {reference['low']:.2f}  <-- ENTRY REFERENCE")
#         print(f"Close: {reference['close']:.2f}")
#         print("This reference LOW remains fixed until restart.")
#         print("================================================\n")

#         # We only need future completed BTC 5m candles to refresh the option.
#         self.btc_reference_feed.callback = self.on_btc_5m_close

#     # --------------------------------------------------------
#     # OPTION CONTRACT REFRESH / REAL-TIME SYMBOL UPDATE
#     # --------------------------------------------------------

#     def refresh_option_contract(self, initial=False):
#         with self.trade_lock:
#             if self.position:
#                 print("[CONTRACT] Position is open. Keeping its symbol locked.")
#                 return

#             if self.refresh_in_progress:
#                 return

#             self.refresh_in_progress = True

#         try:
#             expiry, contract = fetch_selected_put()
#             old_symbol = self.app.get("selected_symbol")
#             new_symbol = contract["symbol"]

#             if old_symbol == new_symbol and self.option_feed is not None:
#                 self.expiry = expiry
#                 self.selected_contract = contract
#                 self.app.update(
#                     expiry=expiry,
#                     selected_symbol=new_symbol,
#                     selected_product_id=contract["product_id"],
#                     selected_strike=contract["strike_price"],
#                 )
#                 return

#             if self.ws and old_symbol:
#                 self.send_unsubscribe_option(self.ws, old_symbol)

#             self.expiry = expiry
#             self.selected_contract = contract

#             self.app.update(
#                 expiry=expiry,
#                 selected_symbol=new_symbol,
#                 selected_product_id=contract["product_id"],
#                 selected_strike=contract["strike_price"],
#                 option_rsi=None,
#                 last_option_candle_close=None,
#             )

#             self.quotes.pop(old_symbol, None)

#             self.option_feed = CandleFeed(
#                 new_symbol,
#                 OPTION_TIMEFRAME,
#                 OPTION_CANDLE_SECONDS,
#                 history_count=HISTORY_CANDLES,
#             )
#             self.option_feed.callback = self.on_option_1m_close

#             print("\n========== PUT CONTRACT SELECTED / UPDATED ==========")
#             print("Expiry:", expiry)
#             print("Symbol:", new_symbol)
#             print("Strike:", contract["strike_price"])
#             print("Product ID:", contract["product_id"])
#             print("ITM distance target:", ITM_POINTS, "BTC points")

#             historical = self.option_feed.get_candles()
#             if historical:
#                 last_candle = historical[-1]
#                 last_close_time = last_candle["time"] + OPTION_CANDLE_SECONDS
#                 last_rsi = calculate_rsi(historical)
#                 self.app.update(option_rsi=last_rsi)
#                 print(
#                     f"[UPDATED SYMBOL LAST CLOSE] "
#                     f"{ist_text(last_close_time)} | {new_symbol} "
#                     f"| Close={last_candle['close']:.4f} "
#                     f"| RSI(14)={last_rsi if last_rsi is not None else 'NOT READY'}"
#                 )
#             else:
#                 print("[UPDATED SYMBOL] Waiting for completed 1-minute candles.")

#             print("=====================================================\n")

#             if self.ws:
#                 self.subscribe_option(self.ws)

#         finally:
#             with self.trade_lock:
#                 self.refresh_in_progress = False

#     def restore_locked_contract(self):
#         saved = self.position
#         self.expiry = saved.get("expiry")
#         self.selected_contract = {
#             "symbol": saved["symbol"],
#             "product_id": int(saved["product_id"]),
#             "strike_price": float(saved.get("strike_price") or 0),
#         }

#         self.app.update(
#             expiry=self.expiry,
#             selected_symbol=saved["symbol"],
#             selected_product_id=int(saved["product_id"]),
#             selected_strike=float(saved.get("strike_price") or 0),
#             position=self.position,
#         )

#         self.option_feed = CandleFeed(
#             saved["symbol"],
#             OPTION_TIMEFRAME,
#             OPTION_CANDLE_SECONDS,
#             history_count=HISTORY_CANDLES,
#         )
#         self.option_feed.callback = self.on_option_1m_close

#     # --------------------------------------------------------
#     # STARTUP RECONCILIATION — USE ONLY SAVED ORDER IDS
#     # --------------------------------------------------------

    
#     def reconcile_saved_position(self):
#         position = self.position

#         if not position:
#             return

#         product_id = int(position["product_id"])
#         stop_id = position.get("stop_order_id")
#         target_id = position.get("target_order_id")

#         if not stop_id or not target_id:
#             self.app.update(trading_enabled=False)
#             raise RuntimeError(
#                 "Saved live position is missing its stop-loss or target "
#                 "order ID. Trading disabled. Verify the position and "
#                 "orders manually on Delta."
#             )

#     # First verify the actual exchange position.
#     exchange_position = authenticated_api(
#         "GET",
#         "/v2/positions",
#         params={"product_id": product_id},
#     )

#     if isinstance(exchange_position, list):
#         matching = [
#             p for p in exchange_position
#             if int(p.get("product_id") or 0) == product_id
#         ]
#         exchange_position = matching[0] if matching else {}

#     if not isinstance(exchange_position, dict):
#         raise RuntimeError(
#             "Unexpected Delta position response. "
#             "Trading halted for manual verification."
#         )

#     size = int(exchange_position.get("size") or 0)

#     # Fetch only this strategy's saved exit order IDs.
#     stop_order = authenticated_api(
#         "GET", f"/v2/orders/{stop_id}"
#     )
#     target_order = authenticated_api(
#         "GET", f"/v2/orders/{target_id}"
#     )

#     if not isinstance(stop_order, dict) or not isinstance(target_order, dict):
#         raise RuntimeError(
#             "Could not verify both saved exit orders. "
#             "Trading halted for manual verification."
#         )

#     stop_state = stop_order.get("state")
#     target_state = target_order.get("state")

#     active_states = ("open", "pending")

#     # Position is still open: both protective orders must be active.
#     if size > 0:
#         if (
#             stop_state not in active_states
#             or target_state not in active_states
#         ):
#             self.app.update(trading_enabled=False)
#             raise RuntimeError(
#                 "Exchange position is still OPEN, but one or both "
#                 "protective orders are not confirmed active. "
#                 "Trading disabled. Check Delta immediately."
#             )

#         print("[RECOVERY] Live position confirmed on Delta.")
#         print("[RECOVERY] Stop order ID:", stop_id, stop_state)
#         print("[RECOVERY] Target order ID:", target_id, target_state)
#         print("[RECOVERY] Resuming monitoring. No new entry will be placed.")
#         return

#     # Position is flat: cancel any remaining active strategy exit order.
#     if size == 0:
#         for order_id, order_state in (
#             (stop_id, stop_state),
#             (target_id, target_state),
#         ):
#             if order_state in active_states:
#                 self.cancel_own_order(order_id)

#         # Verify both orders again after cancellation attempts.
#         stop_check = authenticated_api(
#             "GET", f"/v2/orders/{stop_id}"
#         )
#         target_check = authenticated_api(
#             "GET", f"/v2/orders/{target_id}"
#         )

#         if not isinstance(stop_check, dict) or not isinstance(target_check, dict):
#             raise RuntimeError(
#                 "Could not verify exit order status after cancellation. "
#                 "Trading halted for manual verification."
#             )

#         stop_final = stop_check.get("state")
#         target_final = target_check.get("state")

#         if (
#             stop_final in active_states
#             or target_final in active_states
#         ):
#             self.app.update(trading_enabled=False)
#             raise RuntimeError(
#                 "Exchange position is flat, but a strategy exit order "
#                 "is still active. Trading disabled."
#             )

#         if stop_final == "closed":
#             reason = "stop_loss"
#         elif target_final == "closed":
#             reason = "target"
#         else:
#             reason = "exchange_position_flat"

#         print("[RECOVERY] Delta confirms the position is flat.")
#         print("[RECOVERY] Both strategy exit orders are inactive.")

#         self.finish_live_trade(
#             reason,
#             stop_check,
#             target_check,
#             allow_new_entry=False,
#         )
#         return

#     # A negative size is unexpected for this long PUT-buy strategy.
#     self.app.update(trading_enabled=False)
#     raise RuntimeError(
#         f"Unexpected exchange position size: {size}. "
#         "Trading disabled for manual verification."
#     )


#     # --------------------------------------------------------
#     # WEBSOCKET SUBSCRIPTIONS
#     # --------------------------------------------------------

#     @staticmethod
#     def send_subscribe(ws, channels):
#         ws.send(json.dumps({
#             "type": "subscribe",
#             "payload": {"channels": channels},
#         }))

#     @staticmethod
#     def send_unsubscribe_option(ws, symbol):
#         try:
#             ws.send(json.dumps({
#                 "type": "unsubscribe",
#                 "payload": {
#                     "channels": [
#                         {"name": "ob_l1", "symbols": [symbol]},
#                         {"name": "trades", "symbols": [symbol]},
#                     ]
#                 },
#             }))
#         except Exception as exc:
#             print("[WS] Could not unsubscribe old symbol:", exc)

#     def subscribe_option(self, ws):
#         symbol = self.app.get("selected_symbol")
#         if not symbol:
#             return

#         self.send_subscribe(ws, [
#             {"name": "ob_l1", "symbols": [symbol]},
#             {"name": "trades", "symbols": [symbol]},
#         ])
#         print("[WS] Subscribed to PUT:", symbol)

#     def on_open(self, ws):
#         self.ws = ws
#         print("[WS] Connected to Delta public market feed.")

#         self.send_subscribe(ws, [
#             {"name": "ticker", "symbols": [BTC_SYMBOL]},
#         ])
#         self.subscribe_option(ws)

#     # --------------------------------------------------------
#     # WEBSOCKET MESSAGE HANDLER
#     # --------------------------------------------------------

#     def on_message(self, ws, message):
#         try:
#             data = json.loads(message)
#             message_type = data.get("type")
#             symbol = data.get("sy")

#             if message_type == "ticker" and symbol == BTC_SYMBOL:
#                 raw_price = data.get("sp")
#                 if raw_price is None:
#                     return

#                 self.btc_spot = float(raw_price)
#                 self.app.update(btc_spot=self.btc_spot)

#                 # Update the live BTC 5-minute feed.
#                 # This does NOT change the fixed startup reference LOW.
#                 if self.btc_reference_feed:
#                     self.btc_reference_feed.on_tick(
#                         self.btc_spot,
#                         data.get("ts")
#                     )

#                 self.try_entry()
#                 return

#             selected_symbol = self.app.get("selected_symbol")
#             active_symbol = (
#                 self.position.get("symbol") if self.position else None
#             )

#             if symbol not in (selected_symbol, active_symbol):
#                 return

#             if message_type == "ob_l1":
#                 bid = data.get("bp")
#                 ask = data.get("ap")
#                 if bid is None or ask is None:
#                     return

#                 bid = float(bid)
#                 ask = float(ask)
#                 if bid <= 0 or ask <= 0 or ask < bid:
#                     return

#                 self.quotes[symbol] = {
#                     "bid": bid,
#                     "ask": ask,
#                     "time": time.time(),
#                 }

#                 self.try_entry()
#                 return

#             if message_type == "trades":
#                 raw_price = data.get("p")
#                 if raw_price is None:
#                     return

#                 price = float(raw_price)
#                 trade_time = data.get("t")

#                 if symbol == selected_symbol and self.option_feed:
#                     self.option_feed.on_tick(price, trade_time)

#         except Exception as exc:
#             print("[WS MESSAGE ERROR]", exc)

#     # --------------------------------------------------------
#     # CANDLE CLOSE CALLBACKS
#     # --------------------------------------------------------

#     def on_btc_5m_close(self, candle):
#         close_time = candle["time"] + 300
#         print(
#             f"[BTC 5M CLOSED] {ist_text(close_time)} "
#             f"| O={candle['open']:.2f} "
#             f"H={candle['high']:.2f} "
#             f"L={candle['low']:.2f} "
#             f"C={candle['close']:.2f} "
#             f"| Fixed startup LOW={self.app.get('reference_low'):.2f}"
#         )

#         if (
#             REFRESH_CONTRACT_EVERY_BTC_5M_CLOSE
#             and not self.position
#         ):
#             threading.Thread(
#                 target=self.refresh_option_contract,
#                 kwargs={"initial": False},
#                 daemon=True,
#             ).start()

#     def on_option_1m_close(self, candle):
#         if not self.option_feed:
#             return

#         candles = self.option_feed.get_candles()
#         rsi = calculate_rsi(candles)
#         close_time = candle["time"] + OPTION_CANDLE_SECONDS
#         symbol = self.option_feed.symbol

#         self.app.update(
#             option_rsi=rsi,
#             last_option_candle_close={
#                 "time": close_time,
#                 "close": float(candle["close"]),
#                 "symbol": symbol,
#             },
#         )

#         print(
#             f"[PUT 1M CLOSED] {ist_text(close_time)} "
#             f"| {symbol} "
#             f"| Close={float(candle['close']):.4f} "
#             f"| RSI(14)={rsi if rsi is not None else 'NOT READY'}"
#         )

#         self.try_entry()

#     # ========================================================
#     # ENTRY CONDITIONS — CUSTOMIZE YOUR STRATEGY HERE
#     # ========================================================
#     #
#     # CURRENT RULES (BOTH MUST PASS):
#     # 1) Completed PUT 1-minute RSI(14) is STRICTLY greater than 5.
#     # 2) Live BTC spot is STRICTLY below the LOW of the latest completed
#     #    BTC 5-minute candle captured at startup. That reference LOW stays
#     #    fixed until the program is restarted.
#     #
#     # To change your strategy, edit the two clearly marked condition blocks
#     # below. Keep the return format: (passed: bool, rsi: float|None, reason: str).
#     # ========================================================

#     def entry_conditions(self):
#         candles = self.option_feed.get_candles() if self.option_feed else []
#         rsi = calculate_rsi(candles)

#         if rsi is None:
#             return False, rsi, "Waiting for completed PUT RSI data."

#         # ----------------------------------------------------
#         # ENTRY RULE 1 — PUT OPTION RSI
#         # EDIT THIS BLOCK to change the PUT RSI entry condition.
#         # Current rule: completed 1-minute PUT RSI(14) > RSI_ENTRY_LEVEL.
#         # ----------------------------------------------------
#         if rsi <= RSI_ENTRY_LEVEL:
#             return False, rsi, (
#                 f"PUT RSI={rsi:.2f} is not above {RSI_ENTRY_LEVEL}"
#             )

#         # ----------------------------------------------------
#         # ENTRY RULE 2 — BTC SPOT BREAKDOWN
#         # EDIT THIS BLOCK to change the BTC spot/reference condition.
#         # Current rule: live BTC spot < fixed startup BTC 5-minute LOW.
#         # ----------------------------------------------------
#         reference_low = self.app.get("reference_low")
#         btc_spot = self.btc_spot

#         if reference_low is None or btc_spot is None:
#             return False, rsi, "Waiting for BTC spot/reference LOW."

#         btc_condition = btc_spot < float(reference_low)

#         reason = (
#             f"PUT RSI(14)={rsi:.2f} > {RSI_ENTRY_LEVEL}: TRUE\n"
#             f"BTC Spot={btc_spot:.2f}\n"
#             f"Fixed BTC 5M LOW={reference_low:.2f}\n"
#             f"BTC below reference LOW: {btc_condition}"
#         )

#         return btc_condition, rsi, reason

#     def try_entry(self):
#         with self.trade_lock:
#             if self.position:
#                 return

#             if not self.app.get("trading_enabled"):
#                 return

#             if self.refresh_in_progress:
#                 return

#             selected = self.selected_contract
#             symbol = self.app.get("selected_symbol")
#             product_id = self.app.get("selected_product_id")

#             if not selected or not symbol or not product_id:
#                 return

#             passed, rsi, reason = self.entry_conditions()

#             # RSI must pass before printing the BTC comparison.
#             if rsi is None or rsi <= RSI_ENTRY_LEVEL:
#                 return

#             # Print the entry check at most once every 5 seconds.
#             now = time.monotonic()
#             if now - self.last_entry_signal_log >= 5:
#                 print("\n========== ENTRY SIGNAL CHECKED ==========")
#                 print(f"Entry check time: {datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S IST')}")
#                 print(reason)
#                 if passed:
#                     print("ENTRY SIGNAL: PASSED")
#                 else:
#                     print("ENTRY SIGNAL: WAITING FOR BTC BREAKDOWN")
#                 print("===========================================\n")
#                 self.last_entry_signal_log = now

#             if not passed:
#                 return

#             quote = self.quotes.get(symbol)
#             if not quote:
#                 print("[ENTRY WAIT] Conditions passed, waiting for PUT ask quote.")
#                 return

#             if time.time() - quote["time"] > MAX_QUOTE_AGE_SECONDS:
#                 print("[ENTRY WAIT] PUT quote is stale.")
#                 return

#             print("\n========== LIVE ENTRY CONDITIONS PASSED ==========")
#             print(reason)
#             print("Symbol:", symbol)
#             print("Ask:", quote["ask"])
#             print("Quantity (lots):", QUANTITY_LOTS)
#             print("Submitting LIVE market BUY.")
#             print("==================================================")

#             # Live-only: no simulated order or paper-trading branch exists.
#             self.open_live_position(selected, quote["ask"], rsi)

#     # --------------------------------------------------------
#     # LIVE ENTRY — UNIQUE ORDER ID FOR THIS STRATEGY
#     # --------------------------------------------------------

#     def open_live_position(self, contract, ask, rsi):
#         if not settings.LIVE_TRADING:
#             raise RuntimeError("LIVE_TRADING is not true. Live entry blocked.")

#         product_id = int(contract["product_id"])
#         symbol = contract["symbol"]

#         existing = authenticated_api(
#             "GET", "/v2/positions",
#             params={"product_id": product_id},
#         )

#         if isinstance(existing, list):
#             existing = existing[0] if existing else {}

#         if int((existing or {}).get("size") or 0) != 0:
#             print("[ENTRY BLOCKED] Position already exists on this contract.")
#             return

#         client_order_id = f"bmp{int(time.time() * 1000)}"

#         # Same market-entry payload as the working strategy.
#         entry_result = authenticated_api(
#             "POST",
#             "/v2/orders",
#             payload={
#                 "product_id": product_id,
#                 "size": QUANTITY_LOTS,
#                 "side": "buy",
#                 "order_type": "market_order",
#                 "time_in_force": "gtc",
#                 "reduce_only": False,
#                 "client_order_id": client_order_id,
#             },
#         )

#         if not isinstance(entry_result, dict) or not entry_result.get("id"):
#             raise RuntimeError(f"Entry order not confirmed: {entry_result}")

#         entry_order_id = int(entry_result["id"])
#         position_data = None

#         # Confirm actual exchange fill.
#         for _ in range(20):
#             time.sleep(0.4)
#             position_data = authenticated_api(
#                 "GET", "/v2/positions",
#                 params={"product_id": product_id},
#             )

#             if isinstance(position_data, list):
#                 position_data = position_data[0] if position_data else {}

#             if int((position_data or {}).get("size") or 0) > 0:
#                 break

#         if not position_data or int(position_data.get("size") or 0) <= 0:
#             raise RuntimeError(
#                 f"BUY fill not confirmed. Entry order ID: {entry_order_id}"
#             )

#         quantity = abs(int(position_data["size"]))
#         entry_price = Decimal(str(position_data["entry_price"]))

#         sl = entry_price - STOP_LOSS_POINTS
#         target = entry_price + TARGET_POINTS

#         self.position = {
#             "symbol": symbol,
#             "product_id": product_id,
#             "strike_price": float(contract.get("strike_price") or 0),
#             "expiry": str(self.expiry),
#             "quantity": quantity,
#             "entry_price": str(entry_price),
#             "stop_price": str(sl),
#             "target_price": str(target),
#             "entry_order_id": entry_order_id,
#             "entry_client_order_id": client_order_id,
#             "bracket_accepted": False,
#             "entry_time_utc": datetime.now(timezone.utc).isoformat(),
#             "entry_rsi": float(rsi),
#         }

#         self.app.update(position=self.position)
#         self.save_state()

#         # ONE native exchange bracket: SL + target together.
#         # Calculate limit prices 0.1 below each trigger price.
#         sl_limit = sl - BRACKET_LIMIT_GAP
#         target_limit = target - BRACKET_LIMIT_GAP

#         # ONE native exchange bracket: SL + target together.
#         bracket = {
#             "product_id": product_id,
#             "product_symbol": symbol,

#             "stop_loss_order": {
#                 "order_type": "limit_order",
#                 "stop_price": format(sl.normalize(), "f"),
#                 "limit_price": format(sl_limit.normalize(), "f"),
#             },

#             "take_profit_order": {
#                 "order_type": "limit_order",
#                 "stop_price": format(target.normalize(), "f"),
#                 "limit_price": format(target_limit.normalize(), "f"),
#             },

#             "bracket_stop_trigger_method": "last_traded_price",
#         }

#         try:
#             bracket_result = authenticated_api(
#                 "POST",
#                 "/v2/orders/bracket",
#                 payload=bracket,
#             )

#             stop_order_id = (
#                 (bracket_result or {})
#                 .get("stop_loss_order", {})
#                 .get("id")
#             )

#             target_order_id = (
#                 (bracket_result or {})
#                 .get("take_profit_order", {})
#                 .get("id")
#             )

#             if not stop_order_id or not target_order_id:
#                 self.position["bracket_accepted"] = True
#                 self.save_state()

#                 self.app.update(trading_enabled=False)

#                 raise RuntimeError(
#                     "Bracket response did not contain both exit order IDs. "
#                     "Trading disabled. Verify the position and bracket orders "
#                     "directly on Delta before proceeding."
#                 )

#             self.position["stop_order_id"] = int(stop_order_id)
#             self.position["target_order_id"] = int(target_order_id)
#             self.position["bracket_accepted"] = True

#             self.save_state()

#             print("\n========== LIVE ENTRY + BRACKET CONFIRMED ==========")

#             print(f"Symbol          : {symbol}")
#             print(f"Entry Order ID  : {entry_order_id}")
#             print(f"Entry Price     : {entry_price}")
#             print(f"Quantity        : {quantity}")

#             print("\n--- STOP LOSS ---")
#             print(f"Trigger Price   : {bracket_result['stop_loss_order']['stop_price']}")
#             print(f"Limit Price     : {bracket_result['stop_loss_order']['limit_price']}")
#             print(f"SL Order ID     : {bracket_result['stop_loss_order']['id']}")
#             print(f"Order Status    : {bracket_result['stop_loss_order']['state']}")

#             print("\n--- TAKE PROFIT ---")
#             print(f"Trigger Price   : {bracket_result['take_profit_order']['stop_price']}")
#             print(f"Limit Price     : {bracket_result['take_profit_order']['limit_price']}")
#             print(f"Target Order ID : {bracket_result['take_profit_order']['id']}")
#             print(f"Order Status    : {bracket_result['take_profit_order']['state']}")

#             print("=====================================================\n")

#         except Exception as exc:
#             print("[CRITICAL] Exchange bracket placement failed:", exc)
#             print("[CRITICAL] Attempting emergency reduce-only exit.")
#             self.emergency_exit()
#             raise

    

#     def emergency_exit(self):
#         if not self.position:
#             return

#         position = self.position

#         try:
#             exchange_position = authenticated_api(
#                 "GET",
#                 "/v2/positions",
#                 params={"product_id": int(position["product_id"])},
#             )

#             if isinstance(exchange_position, list):
#                 exchange_position = (
#                     exchange_position[0] if exchange_position else {}
#                 )

#             size = int((exchange_position or {}).get("size") or 0)

#             if size == 0:
#                 print("[EMERGENCY EXIT] Exchange already confirms position is flat.")
#                 return

#             if size < 0:
#                 raise RuntimeError(
#                     "Unexpected short position. Refusing automatic emergency sell."
#                 )

#             result = authenticated_api(
#                 "POST",
#                 "/v2/orders",
#                 payload={
#                     "product_id": int(position["product_id"]),
#                     "size": size,
#                     "side": "sell",
#                     "order_type": "market_order",
#                     "reduce_only": True,
#                     "client_order_id": f"bmpem{int(time.time() * 1000)}",
#                 },
#             )

#             print("[EMERGENCY EXIT] Reduce-only order response:", result)

#         except Exception as exc:
#             self.app.update(trading_enabled=False)
#             print("[CRITICAL] Emergency exit failed:", exc)
#             print("[CRITICAL] Check the Delta Exchange position immediately.")
#             raise

#     # --------------------------------------------------------
#     # LIVE POSITION MONITOR — POLL ONLY THIS STRATEGY'S ORDER IDS
#     # --------------------------------------------------------

#     def monitor_live_position(self):
#         if not self.position:
#             return

#         if time.time() - self.last_position_poll < POSITION_CHECK_SECONDS:
#             return

#         self.last_position_poll = time.time()

#         try:
#             result = authenticated_api(
#                 "GET",
#                 "/v2/positions",
#                 params={"product_id": int(self.position["product_id"])},
#             )

#             if isinstance(result, list):
#                 result = result[0] if result else {}

#             size = int((result or {}).get("size") or 0)

#             if size == 0:
#                 self.finish_live_trade("exchange_bracket_exit")

#         except Exception as exc:
#             print("[POSITION MONITOR ERROR]", exc)

#     def cancel_own_order(self, order_id):
#         if not order_id:
#             return

#         try:
#             authenticated_api(
#                 "DELETE",
#                 f"/v2/orders/{order_id}",
#             )
#         except Exception as exc:
#             print(f"[ORDER CANCEL WARNING] Own order {order_id}: {exc}")

#     def finish_live_trade(
#         self,
#         reason,
#         stop_order=None,
#         target_order=None,
#         allow_new_entry=True,
#     ):
#         if not self.position:
#             return

#         closed = dict(self.position)

#         self.trade_history.append({
#             "entry_order_id": closed.get("entry_order_id"),
#             "symbol": closed.get("symbol"),
#             "product_id": closed.get("product_id"),
#             "entry_price": closed.get("entry_price"),
#             "exit_price": None,
#             "exit_reason": reason,
#             "entry_time_utc": closed.get("entry_time_utc"),
#             "exit_time_utc": datetime.now(timezone.utc).isoformat(),
#         })

#         self.position = None
#         self.app.update(position=None)
#         self.save_state()

#         print(
#             "\n[LIVE POSITION CLOSED]",
#             "| Reason:", reason,
#             "| Symbol:", closed.get("symbol"),
#             "| Entry:", closed.get("entry_price"),
#         )

        
#         if allow_new_entry:
#             try:
#                 self.refresh_option_contract()
#             except Exception as exc:
#                 print("[CONTRACT REFRESH AFTER EXIT]", exc)

#         if allow_new_entry:
#             self.try_entry()

#     # --------------------------------------------------------
#     # MANUAL ON / OFF CONTROLS
#     # --------------------------------------------------------

#     def print_status(self):
#         snapshot = self.app.snapshot()

#         print("\n========== STRATEGY STATUS ==========")
#         print("Manual trading:", "ON" if snapshot["trading_enabled"] else "OFF")
#         print("BTC spot:", snapshot["btc_spot"])
#         print("Fixed BTC reference LOW:", snapshot["reference_low"])
#         print("Selected PUT:", snapshot["selected_symbol"])
#         print("Expiry:", snapshot["expiry"])
#         print("RSI(14):", snapshot["option_rsi"])
#         print("Position open:", bool(self.position))

#         if self.position:
#             print("Entry order ID:", self.position.get("entry_order_id"))
#             print("Entry price:", self.position.get("entry_price"))
#             print("Stop Loss:", self.position.get("stop_price"))
#             print("Target:", self.position.get("target_price"))
#             print(
#                 "Exchange bracket accepted:",
#                 self.position.get("bracket_accepted", False)
#             )

#         print("=====================================\n")

#     def command_loop(self):
#         print(
#             "[CONTROL] Type ON to allow entries, OFF to pause new entries, "
#             "STATUS to inspect, QUIT to stop when flat."
#         )

#         while not self.stop_event.is_set():
#             try:
#                 command = input("PART-A CONTROL> ").strip().upper()
#             except EOFError:
#                 return
#             except Exception:
#                 return

#             if command == "ON":
#                 self.app.update(trading_enabled=True)
#                 print("[CONTROL] New entries enabled.")
#                 self.try_entry()

#             elif command == "OFF":
#                 self.app.update(trading_enabled=False)
#                 print(
#                     "[CONTROL] New entries disabled. "
#                     "Any open position will still be monitored."
#                 )

#             elif command == "STATUS":
#                 self.print_status()

#             elif command == "QUIT":
#                 if self.position:
#                     print(
#                         "[CONTROL] Position is open. Use OFF to pause entries; "
#                         "do not quit until this strategy is flat."
#                     )
#                 else:
#                     self.stop_event.set()
#                     if self.ws:
#                         self.ws.close()
#                     print("[CONTROL] Strategy stopping.")
#                     return

#             elif command:
#                 print("Commands: ON, OFF, STATUS, QUIT")

#     # --------------------------------------------------------
#     # STARTUP / MAIN RUN LOOP
#     # --------------------------------------------------------

#     def print_startup_summary(self):
#         print("\n############################################")
#         print(STRATEGY_NAME)
#         print("BTC reference: fixed startup 5m candle LOW")
#         print(f"PUT RSI: {OPTION_TIMEFRAME} RSI({RSI_PERIOD}) > {RSI_ENTRY_LEVEL}")
#         print(f"Strike selection: {ITM_POINTS} points ITM")
#         print("Expiry: tomorrow; otherwise next available expiry")
#         print(f"Stop loss: {STOP_LOSS_POINTS} premium points")
#         print(f"Target: {TARGET_POINTS} premium points")
#         print("Quantity:", QUANTITY_LOTS, "lot(s)")
#         print("Manual trading:", "ON" if self.app.get("trading_enabled") else "OFF")
#         print("Execution mode: LIVE ONLY")
#         print("############################################\n")

#     def monitor_loop(self):
#         while not self.stop_event.is_set():
#             if self.position:
#                 self.monitor_live_position()
#             time.sleep(0.5)

#     def on_error(self, ws, error):
#         print("[WS ERROR]", error)

#     def on_close(self, ws, status_code, message):
#         print("[WS CLOSED]", status_code, message)

#     def run(self):
#         threading.Thread(
#             target=self.command_loop,
#             daemon=True,
#         ).start()

#         threading.Thread(
#             target=self.monitor_loop,
#             daemon=True,
#         ).start()

#         while not self.stop_event.is_set():
#             print("[WS] Connecting to Delta public feed...")

#             ws_app = websocket.WebSocketApp(
#                 WEBSOCKET_URL,
#                 on_open=self.on_open,
#                 on_message=self.on_message,
#                 on_error=self.on_error,
#                 on_close=self.on_close,
#             )
#             self.ws = ws_app

#             try:
#                 ws_app.run_forever(
#                     ping_interval=30,
#                     ping_timeout=10,
#                 )
#             except Exception as exc:
#                 print("[WS CONNECTION ERROR]", exc)

#             if not self.stop_event.is_set():
#                 print("[WS] Reconnecting in 5 seconds...")
#                 time.sleep(5)


# # ============================================================
# # MAIN — THIS MAKES THE FILE RUN FROM VS CODE'S RUN BUTTON
# # ============================================================

# def main():
#     if LIVE_TRADING_REQUIRED and not settings.LIVE_TRADING:
#         raise RuntimeError(
#             "LIVE_TRADING is not true. Live mode is blocked. "
#             "Set LIVE_TRADING=true only after reviewing the strategy and "
#             "confirming the exchange account, position and risk settings."
#         )

#     if not settings.DELTA_API_KEY or not settings.DELTA_API_SECRET:
#         raise RuntimeError(
#             "Delta API credentials are missing. Check "
#             "Delta_Exchange/credentials.crs without sharing its contents."
#         )

#     print("[LIVE MODE] Authorization is enabled.")
#     print("[SAFETY] New entries start OFF. Type ON only when ready.")

#     strategy = BTCManualPutStrategy()
#     strategy.run()


# if __name__ == "__main__":
#     main()