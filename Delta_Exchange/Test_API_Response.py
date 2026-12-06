"""
Test_Entry_Response.py

Submits ONE market BUY for the exact Delta option symbol.
Prints only the complete BUY order API response.

WARNING: Running this file submits a REAL live order.
"""

import os
import sys
import json
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(BASE_DIR)
sys.path.insert(0, os.path.join(BASE_DIR, "Delta_Exchange"))

from client import DeltaClient


SYMBOL = "P-BTC-44800-061226"
QUANTITY_LOTS = 1

client = DeltaClient()


def get_product_id():
    """Find the product ID without printing the products-list response."""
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

    try:
        # Exactly one BUY POST request. No automatic retry.
        response = client.request(
            method="POST",
            path="/v2/orders",
            payload=payload,
            authenticated=True,
        )

        # Print only the complete response returned by the BUY request.
        print(json.dumps(response, indent=2, default=str))

    except Exception as exc:
        print("BUY API request raised an exception:", repr(exc))
        print("No retry was attempted.")
        print("Client order ID:", client_order_id)


if __name__ == "__main__":
    main()