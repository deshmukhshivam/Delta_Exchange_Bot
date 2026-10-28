
from client import DeltaClient
from datetime import datetime, timedelta, timezone


def main():
    client = DeltaClient()

    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(hours=1)

    params = {
        "resolution": "5m",
        "symbol": "BTCUSD",
        "start": int(start_time.timestamp()),
        "end": int(end_time.timestamp()),
    }

    print("Fetching BTC five-minute candles...")

    response = client.request(
        method="GET",
        path="/v2/history/candles",
        params=params,
        authenticated=False,
    )

    if not response.get("success"):
        print("Candle request failed:", response)
        return

    candles = response.get("result") or []
    print("Candles received:", len(candles))

    if candles:
        print("Most recent candle:", candles[-1])
    else:
        print("No candles returned for this time range.")


if __name__ == "__main__":
    main()
