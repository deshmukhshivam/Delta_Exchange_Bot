
from client import DeltaClient


def main():
    client = DeltaClient()
    symbol = "XAUTUSD"

    print(f"Testing Gold ticker: {symbol}")

    response = client.request(
        method="GET",
        path=f"/v2/tickers/{symbol}",
        authenticated=False,
    )

    ticker = response.get("result")

    if not response.get("success") or not isinstance(ticker, dict):
        print("Ticker request failed:", response)
        return

    print("Ticker retrieved successfully!")
    print("Symbol:", ticker.get("symbol"))
    print("Close/LTP:", ticker.get("close"))
    print("Mark price:", ticker.get("mark_price"))


if __name__ == "__main__":
    main()
