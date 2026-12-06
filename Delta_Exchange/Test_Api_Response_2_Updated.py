"""
Test_Api_Response_2.py

PRIMARY BUY + INDEPENDENT STOP-LOSS / TARGET ORDER TEST

Execution sequence:
1. Resolve the configured live option product.
2. Submit one REAL market BUY.
3. Save the complete BUY response and primary-order identity immediately.
4. Calculate SL and target from the actual average fill price.
5. Save calculated trigger and limit prices BEFORE placing exits.
6. Place the SL SELL stop-limit order first.
7. Save its complete response and exchange order ID immediately.
8. Place the Target SELL stop-limit order.
9. Save its complete response and exchange order ID.
10. Print a compact summary table only.

IMPORTANT:
- Running this file submits a REAL live BUY and may submit two REAL SELL orders.
- Do not rerun after an uncertain network error. Check the saved JSON and Delta account first.
- Both exits are reduce-only and use the exact product ID and filled quantity
  returned by the primary BUY.
- The two exits are independent orders. This file does not cancel a sibling.
"""

# ============================================================
# BLOCK 1 — IMPORTS AND PROJECT PATHS
# ============================================================

import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent

if (SCRIPT_DIR / "client.py").exists():
    PROJECT_DIR = SCRIPT_DIR.parent
    DELTA_DIR = SCRIPT_DIR
else:
    PROJECT_DIR = SCRIPT_DIR
    DELTA_DIR = PROJECT_DIR / "Delta_Exchange"

os.chdir(PROJECT_DIR)
sys.path.insert(0, str(DELTA_DIR))

from client import DeltaClient


# ============================================================
# BLOCK 2 — USER SETTINGS
# ============================================================

SYMBOL = "P-BTC-44800-061226"
QUANTITY_LOTS = 1

STOP_LOSS_POINTS = Decimal("100")
TARGET_POINTS = Decimal("100")

# For SELL exits, place the limit price 5 points below its trigger.
EXIT_LIMIT_OFFSET_POINTS = Decimal("0.1")

# Leave unset to use Delta's default trigger method.
# Supported examples: mark_price, last_traded_price, spot_price.
STOP_TRIGGER_METHOD = None

DATA_DIR = PROJECT_DIR / "data"
TRADE_FILE = DATA_DIR / "test_trade.json"

client = DeltaClient()


# ============================================================
# BLOCK 3 — COMMON HELPERS
# ============================================================

def utc_now():
    return datetime.now(timezone.utc).isoformat()


def save_trade(trade):
    """Atomically save the complete primary trade and its exit-order records."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    temporary_file = TRADE_FILE.with_suffix(".json.tmp")

    with temporary_file.open("w", encoding="utf-8") as file:
        json.dump(trade, file, indent=2, default=str)
        file.flush()
        os.fsync(file.fileno())

    os.replace(temporary_file, TRADE_FILE)


def decimal_string(value):
    """Return a clean non-scientific Decimal string."""
    return format(Decimal(str(value)), "f")


def get_product_id():
    """Resolve the exact configured live symbol without printing the API dump."""
    response = client.request(
        method="GET",
        path="/v2/products",
        params={"states": "live", "page_size": 1000},
        authenticated=False,
    )

    if not isinstance(response, dict) or not response.get("success"):
        raise RuntimeError("Product lookup failed. No BUY was submitted.")

    products = response.get("result") or []
    if isinstance(products, dict):
        products = products.get("data", [])

    for product in products:
        if product.get("symbol") == SYMBOL:
            product_id = product.get("id", product.get("product_id"))
            if product_id is not None:
                return int(product_id)

    raise RuntimeError(f"Live product {SYMBOL} was not found. No BUY was submitted.")


# ============================================================
# BLOCK 4 — CLEAN TERMINAL SUMMARY TABLE
# ============================================================

def print_summary(trade):
    rows = [
        ("Primary BUY ID", trade.get("entry_order_id", "-")),
        ("Symbol", trade.get("symbol") or SYMBOL),
        ("Product ID", trade.get("product_id", "-")),
        ("Filled Quantity", trade.get("filled_quantity", "-")),
        ("Entry Price", trade.get("entry_price", "-")),
        (
            "SL Order",
            trade.get("stop_loss_order_id")
            or trade.get("stop_loss_order_status", "NOT PLACED"),
        ),
        (
            "SL Trigger / Limit",
            (
                f'{trade.get("stop_loss_trigger_price")} / '
                f'{trade.get("stop_loss_limit_price")}'
            ) if trade.get("stop_loss_trigger_price") is not None else "-",
        ),
        (
            "Target Order",
            trade.get("target_order_id")
            or trade.get("target_order_status", "NOT PLACED"),
        ),
        (
            "Target Trigger / Limit",
            (
                f'{trade.get("target_trigger_price")} / '
                f'{trade.get("target_limit_price")}'
            ) if trade.get("target_trigger_price") is not None else "-",
        ),
        ("Trade Status", trade.get("status", "UNKNOWN")),
    ]

    if trade.get("last_execution_error"):
        rows.append(("Execution Note", trade["last_execution_error"]))

    key_width = max(max(len(str(k)) for k, _ in rows), len("FIELD"))
    value_width = max(max(len(str(v)) for _, v in rows), len("VALUE"))
    border = f"+-{'-' * key_width}-+-{'-' * value_width}-+"

    print("\n" + border)
    print(f"| {'FIELD':<{key_width}} | {'VALUE':<{value_width}} |")
    print(border)
    for key, value in rows:
        print(f"| {str(key):<{key_width}} | {str(value):<{value_width}} |")
    print(border + "\n")


# ============================================================
# BLOCK 5 — PRIMARY BUY ORDER
# ============================================================

def place_primary_buy(product_id):
    """Submit exactly one market BUY. Never automatically retry this POST."""
    client_order_id = (
        "entrytest" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S%f")
    )

    payload = {
        "product_id": product_id,
        "size": QUANTITY_LOTS,
        "side": "buy",
        "order_type": "market_order",
        "time_in_force": "gtc",
        "reduce_only": False,
        "client_order_id": client_order_id,
    }

    response = client.request(
        method="POST",
        path="/v2/orders",
        payload=payload,
        authenticated=True,
    )

    if not isinstance(response, dict) or not response.get("success"):
        raise RuntimeError(
            "BUY response was not successful. Check Delta before retrying."
        )

    result = response.get("result")
    if not isinstance(result, dict) or not result.get("id"):
        raise RuntimeError(
            "BUY response did not contain an order ID. Check Delta before retrying."
        )

    return response, result


# ============================================================
# BLOCK 6 — PRIMARY TRADE REGISTRATION AND FIRST SAVE
# ============================================================

def build_and_save_primary_trade(response, result, requested_product_id):
    """Save primary BUY identity and complete response before exit processing."""
    requested_size = int(result.get("size") or QUANTITY_LOTS)
    unfilled_size = int(result.get("unfilled_size") or 0)
    filled_size = requested_size - unfilled_size

    trade = {
        "status": "PRIMARY_BUY_RESPONSE_SAVED",
        "primary_order_id": int(result["id"]),
        "entry_order_id": int(result["id"]),
        "entry_client_order_id": result.get("client_order_id"),
        "product_id": int(result.get("product_id") or requested_product_id),
        "symbol": result.get("product_symbol") or SYMBOL,
        "side": result.get("side"),
        "order_type": result.get("order_type"),
        "requested_quantity": requested_size,
        "unfilled_quantity": unfilled_size,
        "filled_quantity": filled_size,
        "entry_price": None,
        "entry_state": result.get("state"),
        "entry_time_utc": result.get("created_at"),
        "entry_api_response": response,
        "stop_loss_points": decimal_string(STOP_LOSS_POINTS),
        "target_points": decimal_string(TARGET_POINTS),
        "exit_limit_offset_points": decimal_string(EXIT_LIMIT_OFFSET_POINTS),
        "stop_loss_trigger_price": None,
        "stop_loss_limit_price": None,
        "target_trigger_price": None,
        "target_limit_price": None,
        "stop_loss_order_id": None,
        "target_order_id": None,
        "stop_loss_order_status": "NOT PLACED",
        "target_order_status": "NOT PLACED",
        "stop_loss_api_response": None,
        "target_api_response": None,
        "created_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
    }

    save_trade(trade)
    return trade


# ============================================================
# BLOCK 7 — CALCULATE AND SAVE EXIT PRICES
# ============================================================

def calculate_and_save_exit_prices(trade):
    """Calculate from actual average fill and persist prices before exit POSTs."""
    raw_fill_price = trade["entry_api_response"]["result"].get(
        "average_fill_price"
    )

    if raw_fill_price in (None, ""):
        trade["status"] = "ENTRY_FILLED_PRICE_MISSING"
        trade["updated_at_utc"] = utc_now()
        save_trade(trade)
        raise RuntimeError("Average fill price missing. Exit orders were not placed.")

    if trade["filled_quantity"] <= 0:
        trade["status"] = "ENTRY_NOT_FILLED"
        trade["updated_at_utc"] = utc_now()
        save_trade(trade)
        raise RuntimeError("No filled BUY quantity. Exit orders were not placed.")

    entry_price = Decimal(str(raw_fill_price))

    sl_trigger = entry_price - STOP_LOSS_POINTS
    sl_limit = sl_trigger - EXIT_LIMIT_OFFSET_POINTS
    target_trigger = entry_price + TARGET_POINTS
    target_limit = target_trigger - EXIT_LIMIT_OFFSET_POINTS

    trade.update({
        "entry_price": decimal_string(entry_price),
        "stop_loss_trigger_price": decimal_string(sl_trigger),
        "stop_loss_limit_price": decimal_string(sl_limit),
        "target_trigger_price": decimal_string(target_trigger),
        "target_limit_price": decimal_string(target_limit),
        "status": "PRIMARY_SAVED_EXIT_PRICES_SAVED",
        "updated_at_utc": utc_now(),
    })

    # Critical: save calculated details BEFORE either exit order is submitted.
    save_trade(trade)
    return trade


# ============================================================
# BLOCK 8 — BUILD AND PLACE ONE REDUCE-ONLY EXIT ORDER
# ============================================================

def place_exit_order(trade, exit_kind):
    """
    Place one independent SELL stop-limit order.

    Delta fields:
      stop_price       = trigger price
      limit_price      = execution limit after trigger
      stop_order_type  = stop_loss_order / take_profit_order
    """
    if exit_kind == "stop_loss":
        stop_type = "stop_loss_order"
        trigger_price = trade["stop_loss_trigger_price"]
        limit_price = trade["stop_loss_limit_price"]
        client_order_id = f"SL{trade['primary_order_id']}"
    else:
        stop_type = "take_profit_order"
        trigger_price = trade["target_trigger_price"]
        limit_price = trade["target_limit_price"]
        client_order_id = f"TP{trade['primary_order_id']}"

    payload = {
        "product_id": int(trade["product_id"]),
        "size": int(trade["filled_quantity"]),
        "side": "sell",
        "order_type": "limit_order",
        "limit_price": str(limit_price),
        "stop_order_type": stop_type,
        "stop_price": str(trigger_price),
        "time_in_force": "gtc",
        "reduce_only": True,
        "client_order_id": client_order_id,
    }

    if STOP_TRIGGER_METHOD:
        payload["stop_trigger_method"] = STOP_TRIGGER_METHOD

    # Exactly one POST for this child. Never auto-retry after an exception.
    response = client.request(
        method="POST",
        path="/v2/orders",
        payload=payload,
        authenticated=True,
    )

    if not isinstance(response, dict) or not response.get("success"):
        raise RuntimeError(f"{exit_kind} order API response was unsuccessful.")

    result = response.get("result")
    if not isinstance(result, dict) or not result.get("id"):
        raise RuntimeError(
            f"{exit_kind} response did not contain an exchange order ID."
        )

    return payload, response, result


# ============================================================
# BLOCK 9 — SAVE EACH CHILD ORDER IMMEDIATELY
# ============================================================

def save_exit_result(trade, exit_kind, payload, response, result):
    """Persist each child ID and full API response immediately."""
    if exit_kind == "stop_loss":
        trade["stop_loss_order_id"] = int(result["id"])
        trade["stop_loss_order_status"] = result.get("state", "SUBMITTED")
        trade["stop_loss_order_payload"] = payload
        trade["stop_loss_api_response"] = response
    else:
        trade["target_order_id"] = int(result["id"])
        trade["target_order_status"] = result.get("state", "SUBMITTED")
        trade["target_order_payload"] = payload
        trade["target_api_response"] = response

    trade["updated_at_utc"] = utc_now()
    save_trade(trade)


# ============================================================
# BLOCK 10 — MAIN EXECUTION SEQUENCE
# ============================================================

def main():
    trade = None

    try:
        # 10.1 Resolve the exact product before placing the BUY.
        product_id = get_product_id()

        # 10.2 Place one new primary BUY.
        buy_response, buy_result = place_primary_buy(product_id)

        # 10.3 Save primary BUY response and identity immediately.
        trade = build_and_save_primary_trade(
            buy_response, buy_result, product_id
        )

        # 10.4 Calculate exits from actual fill and save before exit POSTs.
        trade = calculate_and_save_exit_prices(trade)

        # 10.5 Place SL first; save its exchange ID and response immediately.
        trade["stop_loss_order_status"] = "SUBMISSION_STARTED"
        save_trade(trade)

        try:
            sl_payload, sl_response, sl_result = place_exit_order(
                trade, "stop_loss"
            )
            save_exit_result(
                trade, "stop_loss", sl_payload, sl_response, sl_result
            )
        except Exception as exc:
            trade["stop_loss_order_status"] = "PLACEMENT_FAILED_OR_UNKNOWN"
            trade["stop_loss_error"] = str(exc)
            trade["status"] = "STOP_LOSS_PLACEMENT_FAILED_CHECK_EXCHANGE"
            trade["updated_at_utc"] = utc_now()
            save_trade(trade)
            raise

        # 10.6 Place target only after SL submission succeeds.
        trade["target_order_status"] = "SUBMISSION_STARTED"
        save_trade(trade)

        try:
            target_payload, target_response, target_result = place_exit_order(
                trade, "target"
            )
            save_exit_result(
                trade, "target", target_payload, target_response, target_result
            )
        except Exception as exc:
            trade["target_order_status"] = "PLACEMENT_FAILED_OR_UNKNOWN"
            trade["target_error"] = str(exc)
            trade["status"] = "SL_ACTIVE_TARGET_PLACEMENT_FAILED_CHECK_EXCHANGE"
            trade["updated_at_utc"] = utc_now()
            save_trade(trade)
            raise

        # 10.7 Both child orders have exchange IDs and saved responses.
        trade["status"] = "OPEN_BOTH_EXIT_ORDERS_SUBMITTED"
        trade["updated_at_utc"] = utc_now()
        save_trade(trade)

    except Exception as exc:
        if trade is not None:
            trade["last_execution_error"] = str(exc)
            trade["updated_at_utc"] = utc_now()
            save_trade(trade)
            print_summary(trade)
        else:
            # Keep terminal output in the same clean table format, even if
            # execution stops before a primary trade record is available.
            print_summary({
                "status": "STOPPED_BEFORE_TRADE_REGISTRATION",
                "last_execution_error": str(exc),
            })
        return

    # The only normal terminal output is this clean summary table.
    print_summary(trade)


if __name__ == "__main__":
    main()