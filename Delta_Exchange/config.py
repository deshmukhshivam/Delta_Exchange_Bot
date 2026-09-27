import os
from dotenv import load_dotenv

load_dotenv()


class Settings:

    DELTA_API_KEY = os.getenv("DELTA_API_KEY")
    DELTA_API_SECRET = os.getenv("DELTA_API_SECRET")

    BASE_URL = os.getenv(
        "DELTA_BASE_URL",
        "https://api.india.delta.exchange"
    )

    WS_URL = os.getenv(
        "DELTA_WS_URL",
        "wss://socket.india.delta.exchange"
    )

    SYMBOL = os.getenv("DELTA_SYMBOL", "BTCUSD")

    PRODUCT_ID = int(
        os.getenv("DELTA_PRODUCT_ID", "27")
    )

    LIVE_TRADING = (
        os.getenv("LIVE_TRADING", "false").lower() == "true"
    )


settings = Settings()