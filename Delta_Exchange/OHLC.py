
import time
import requests
from datetime import datetime
from zoneinfo import ZoneInfo

SYMBOL = "P-BTC-44800-061226"
RESOLUTION = "1m"
BASE_URL = "https://api.india.delta.exchange"

# Exclude the currently forming candle
now = int(time.time())
current_minute = now - (now % 60)
end_time = current_minute - 1
start_time = end_time - (30 * 60)

params = {
    "symbol": SYMBOL,
    "resolution": RESOLUTION,
    "start": start_time,
    "end": end_time
}

response = requests.get(
    f"{BASE_URL}/v2/history/candles",
    params=params,
    timeout=10
)
response.raise_for_status()

data = response.json()

if not data.get("success"):
    raise RuntimeError(f"Delta API error: {data}")

candles = data.get("result", [])

# Keep only completed candles
candles = [
    c for c in candles
    if int(c["time"]) + 60 <= current_minute
]

candles.sort(key=lambda c: int(c["time"]))
candles = candles[-10:]

if len(candles) < 10:
    print(f"Only {len(candles)} completed candles received.")

print(f"\nOHLC: {SYMBOL}")
print("-" * 90)
print(f"{'TIME (IST)':20} {'OPEN':>12} {'HIGH':>12} "
      f"{'LOW':>12} {'CLOSE':>12} {'VOLUME':>12}")
print("-" * 90)

for c in candles:
    candle_time = datetime.fromtimestamp(
        int(c["time"]), ZoneInfo("Asia/Kolkata")
    )

    print(
        f"{candle_time:%Y-%m-%d %H:%M:%S} "
        f"{float(c['open']):12.2f} "
        f"{float(c['high']):12.2f} "
        f"{float(c['low']):12.2f} "
        f"{float(c['close']):12.2f} "
        f"{float(c.get('volume', 0)):12.2f}"
    )

print("-" * 90)
