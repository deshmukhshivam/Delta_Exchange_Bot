
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import math
import sys
import time

from client import DeltaClient
from instruments import get_instrument


IST = ZoneInfo("Asia/Kolkata")

RESOLUTION_SECONDS = {
    "1m": 60,
    "3m": 180,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "2h": 7200,
    "4h": 14400,
    "6h": 21600,
    "1d": 86400,
}


class MarketData:
    def __init__(self):
        self.client = DeltaClient()

    def get_ohlc(
        self,
        instrument_symbol,
        resolution="5m",
        lookback_hours=1,
    ):
        instrument = get_instrument(instrument_symbol)
        exchange_symbol = instrument["underlying_symbol"]

        if not exchange_symbol:
            raise ValueError(
                f"No exchange ticker configured for {instrument_symbol}"
            )

        if resolution not in RESOLUTION_SECONDS:
            raise ValueError(f"Unsupported resolution: {resolution}")

        if lookback_hours <= 0:
            raise ValueError("lookback_hours must be positive.")

        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(hours=lookback_hours)

        params = {
            "resolution": resolution,
            "symbol": exchange_symbol,
            "start": int(start_time.timestamp()),
            "end": int(end_time.timestamp()),
        }

        response = self.client.request(
            method="GET",
            path="/v2/history/candles",
            params=params,
            authenticated=False,
        )

        if not response.get("success"):
            raise RuntimeError(f"Candle request failed: {response}")

        candles = response.get("result") or []

        try:
            candles.sort(key=lambda candle: int(candle["time"]))
        except (KeyError, TypeError, ValueError):
            raise ValueError("Candle data contains an invalid timestamp.")

        return candles

    def get_completed_candles(
        self,
        instrument_symbol,
        resolution="5m",
        lookback_hours=1,
    ):
        candles = self.get_ohlc(
            instrument_symbol=instrument_symbol,
            resolution=resolution,
            lookback_hours=lookback_hours,
        )

        self.validate_candles(candles)

        interval = RESOLUTION_SECONDS[resolution]
        current_time = time.time()

        completed_candles = [
            candle
            for candle in candles
            if int(candle["time"]) + interval <= current_time
        ]

        return completed_candles

    @staticmethod
    def validate_candles(candles):
        required_fields = {"open", "high", "low", "close", "time"}

        if not candles:
            raise ValueError("No candles received.")

        previous_time = None

        for index, candle in enumerate(candles):
            if not isinstance(candle, dict):
                raise ValueError(f"Candle {index} is not a dictionary.")

            missing = required_fields - candle.keys()

            if missing:
                raise ValueError(
                    f"Candle {index} is missing fields: {missing}"
                )

            try:
                open_price = float(candle["open"])
                high_price = float(candle["high"])
                low_price = float(candle["low"])
                close_price = float(candle["close"])
                candle_time = int(candle["time"])
            except (TypeError, ValueError, OverflowError):
                raise ValueError(
                    f"Candle {index} contains invalid price or time data."
                )

            prices = [
                open_price,
                high_price,
                low_price,
                close_price,
            ]

            if any(
                not math.isfinite(price) or price <= 0
                for price in prices
            ):
                raise ValueError(
                    f"Candle {index} contains an invalid price."
                )

            if high_price < max(prices[0], prices[2], prices[3]):
                raise ValueError(f"Candle {index} has an invalid high.")

            if low_price > min(prices[0], prices[1], prices[3]):
                raise ValueError(f"Candle {index} has an invalid low.")

            if previous_time is not None and candle_time <= previous_time:
                raise ValueError(
                    "Candles are not in strictly chronological order."
                )

            previous_time = candle_time

        return True

    @staticmethod
    def check_candle_gaps(candles, resolution):
        interval = RESOLUTION_SECONDS[resolution]
        gaps = []

        for previous, current in zip(candles, candles[1:]):
            previous_time = int(previous["time"])
            current_time = int(current["time"])
            difference = current_time - previous_time

            if difference > interval:
                missing_count = difference // interval - 1

                gaps.append({
                    "after": previous_time,
                    "before": current_time,
                    "missing_intervals": missing_count,
                })

        return gaps

    @staticmethod
    def is_candle_complete(candle, resolution):
        interval = RESOLUTION_SECONDS[resolution]
        candle_start = int(candle["time"])
        current_time = time.time()

        return candle_start + interval <= current_time


if __name__ == "__main__":
    instrument_symbol = (
        sys.argv[1].upper() if len(sys.argv) > 1 else "BTC"
    )

    resolution = "5m"

    market_data = MarketData()

    candles = market_data.get_ohlc(
        instrument_symbol=instrument_symbol,
        resolution=resolution,
        lookback_hours=1,
    )

    print(f"{instrument_symbol} candles received:", len(candles))

    if not candles:
        print("No candles returned.")
        sys.exit(0)

    market_data.validate_candles(candles)
    print("Candle validation passed.")

    gaps = market_data.check_candle_gaps(candles, resolution)

    if gaps:
        print(f"WARNING: Found {len(gaps)} candle gap(s).")

        for gap in gaps:
            after = datetime.fromtimestamp(
                gap["after"], tz=IST
            ).strftime("%Y-%m-%d %H:%M:%S")

            before = datetime.fromtimestamp(
                gap["before"], tz=IST
            ).strftime("%Y-%m-%d %H:%M:%S")

            print(
                f"Gap between {after} and {before} IST; "
                f"expected missing intervals: "
                f"{gap['missing_intervals']}"
            )
    else:
        print("No candle gaps detected.")

    latest_candle = candles[-1]

    if market_data.is_candle_complete(latest_candle, resolution):
        print("Latest candle: complete by timestamp.")
    else:
        print("Latest candle: possibly still forming.")

    last_12_candles = candles[-12:]

    print(
        f"\nLast {len(last_12_candles)} candles "
        "(oldest to newest NOTE: Candle timestamp represents the candle OPENING time.::::"
        
    )

    for candle in last_12_candles:
       
        candle_time = datetime.fromtimestamp(
            int(candle["time"]), tz=IST
        )
        
        print(
            
            f"Candle Open Time: {candle_time.strftime('%Y-%m-%d %H:%M:%S')} IST | "
            f"Open: {candle['open']} | "
            f"High: {candle['high']} | "
            f"Low: {candle['low']} | "
            f"Close: {candle['close']} | "
            f"Volume: {candle.get('volume', 'N/A')}"
        )

    completed_candles = market_data.get_completed_candles(
        instrument_symbol=instrument_symbol,
        resolution=resolution,
        lookback_hours=1,
    )

    print("\nCompleted candles:", len(completed_candles))

    if completed_candles:
        latest_completed = completed_candles[-1]
        completed_time = datetime.fromtimestamp(
            int(latest_completed["time"]), tz=IST
        )

        print(
            "Latest completed candle opening time:",
            completed_time.strftime("%Y-%m-%d %H:%M:%S IST"),
        )
    else:
        print("No completed candles available.")
