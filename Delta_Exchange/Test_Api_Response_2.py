"""
Test_API_Response.py

Stage 1 of the trade-registration test:
- Submits one market BUY for the configured option.
- Prints only the BUY API response.
- Saves the complete response and normalized trade details to JSON.
- Calculates SL/target from the actual average fill price.
- Does NOT place SL/target orders yet.

WARNING: Running this file submits a REAL live BUY order.
"""

import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent

# Supports running this file either from the project root or from
# the project's Delta_Exchange folder.
if (SCRIPT_DIR / "client.py").exists():
    PROJECT_DIR = SCRIPT_DIR.parent
    DELTA_DIR = SCRIPT_DIR
else:
    PROJECT_DIR = SCRIPT_DIR
    DELTA_DIR = PROJECT_DIR / "Delta_Exchange"

os.chdir(PROJECT_DIR)
sys.path.insert(0, str(DELTA_DIR))

from client import DeltaClient


# ------------------------------------------------------------
# SETTINGS
# ------------------------------------------------------------

SYMBOL = "P-BTC-44800-061226"
QUANTITY_LOTS = 1

# Same premium-point distances used by the existing BTC PUT strategy.
STOP_LOSS_POINTS = Decimal("200")
TARGET_POINTS = Decimal("600")

DATA_DIR = PROJECT_DIR / "data"
TRADE_FILE = DATA_DIR / "test_trade.json"

client = DeltaClient()


def get_product_id():
    """Resolve product ID for the exact live symbol. No response printing."""
    response = client.request(
        method="GET",
        path="/v2/products",
        params={"states": "live", "page_size": 1000},
        authenticated=False,
    )

    if not isinstance(response, dict) or not response.get("success"):
        raise RuntimeError("Product lookup failed; BUY order was not submitted.")

    products = response.get("result") or []
    if isinstance(products, dict):
        products = products.get("data", [])

    for product in products:
        if product.get("symbol") == SYMBOL:
            product_id = product.get("id", product.get("product_id"))
            if product_id is not None:
                return int(product_id)

    raise RuntimeError(
        f"Could not find live product {SYMBOL}; BUY order was not submitted."
    )


def save_trade(trade):
    """Atomically save trade details so an interrupted run does not lose them."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    temporary_file = TRADE_FILE.with_suffix(".json.tmp")

    with temporary_file.open("w", encoding="utf-8") as file:
        json.dump(trade, file, indent=2, default=str)
        file.flush()
        os.fsync(file.fileno())

    os.replace(temporary_file, TRADE_FILE)


def main():
    product_id = get_product_id()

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

    # Exactly one BUY POST request. Do not retry after an exception/timeout.
    response = client.request(
        method="POST",
        path="/v2/orders",
        payload=payload,
        authenticated=True,
    )

    # The only API response printed by this script is the BUY response.
    print(json.dumps(response, indent=2, default=str))

    if not isinstance(response, dict) or not response.get("success"):
        raise RuntimeError("BUY request was not successful; trade not registered.")

    result = response.get("result")
    if not isinstance(result, dict) or not result.get("id"):
        raise RuntimeError("BUY response has no order ID; trade not registered.")

    # Use only the actual filled quantity and exchange-reported average fill.
    requested_size = int(result.get("size") or 0)
    unfilled_size = int(result.get("unfilled_size") or 0)
    filled_size = requested_size - unfilled_size

    if filled_size <= 0:
        raise RuntimeError(
            f"BUY order {result.get('id')} has no confirmed filled quantity. "
            "No SL/target calculation or exit orders will be made."
        )

    raw_fill_price = result.get("average_fill_price")
    if raw_fill_price in (None, ""):
        raise RuntimeError(
            f"BUY order {result.get('id')} has filled quantity but no "
            "average_fill_price. Trade response must be reconciled before "
            "calculating exits."
        )

    entry_price = Decimal(str(raw_fill_price))
    stop_loss_price = entry_price - STOP_LOSS_POINTS
    target_price = entry_price + TARGET_POINTS

    trade = {
        "status": "ENTRY_FILLED_EXITS_NOT_PLACED",
        "entry_order_id": int(result["id"]),
        "entry_client_order_id": result.get("client_order_id"),
        "product_id": int(result["product_id"]),
        "symbol": result.get("product_symbol"),
        "side": result.get("side"),
        "order_type": result.get("order_type"),
        "requested_quantity": requested_size,
        "unfilled_quantity": unfilled_size,
        "filled_quantity": filled_size,
        "entry_price": str(entry_price),
        "stop_loss_points": str(STOP_LOSS_POINTS),
        "target_points": str(TARGET_POINTS),
        "stop_loss_price": str(stop_loss_price),
        "target_price": str(target_price),
        "entry_state": result.get("state"),
        "entry_time_utc": result.get("created_at"),
        "entry_api_response": response,
        "stop_loss_order_id": None,
        "target_order_id": None,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    save_trade(trade)


if __name__ == "__main__":
    main()