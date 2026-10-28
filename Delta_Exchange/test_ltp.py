
import sys

from client import DeltaClient
from instruments import get_instrument


def main():
    symbol = sys.argv[1].upper() if len(sys.argv) > 1 else "BTC"

    try:
        instrument = get_instrument(symbol)
    except ValueError as exc:
        print(exc)
        print("Available instruments: BTC, ETH, GOLD")
        return

    client = DeltaClient()
    exchange_symbol = instrument["underlying_symbol"]

    try:
        print(
            f"Fetching {instrument['name']} "
            f"({exchange_symbol})..."
        )

        response = client.request(
            method="GET",
            path=f"/v2/tickers/{exchange_symbol}",
            authenticated=False
        )

        if not response.get("success"):
            print("Ticker request failed:", response)
            return

        ticker = response.get("result", {})

        print("\nTicker retrieved successfully!")
        print("Instrument:", instrument["name"])
        print("Symbol:", ticker.get("symbol"))
        print("Last traded/close price:", ticker.get("close"))
        print("Mark price:", ticker.get("mark_price"))

    except Exception as exc:
        print("Ticker request failed.")
        print(type(exc).__name__, exc)


if __name__ == "__main__":
    main()
