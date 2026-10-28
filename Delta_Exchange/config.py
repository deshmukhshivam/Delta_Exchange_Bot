import os
from dotenv import dotenv_values

# Load credentials from credentials.crs
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CREDENTIALS_FILE = os.path.join(BASE_DIR, "credentials.crs")

credentials = dotenv_values(CREDENTIALS_FILE)


class Settings:
    DELTA_API_KEY = credentials.get("DELTA_API_KEY")
    DELTA_API_SECRET = credentials.get("DELTA_API_SECRET")

    BASE_URL = credentials.get(
        "DELTA_BASE_URL",
        "https://api.india.delta.exchange"
    )

    WS_URL = credentials.get(
        "DELTA_WS_URL",
        "wss://socket.india.delta.exchange"
    )

    SYMBOL = os.getenv("DELTA_SYMBOL", "BTCUSD")

    PRODUCT_ID = int(os.getenv("DELTA_PRODUCT_ID", "27"))

    LIVE_TRADING = (
        os.getenv("LIVE_TRADING", "false").lower() == "true"
    )


settings = Settings()