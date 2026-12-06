
import os
from pathlib import Path

from dotenv import load_dotenv

# Locate Guardian project directory
GUARDIAN_DIR = Path(__file__).resolve().parents[1]

# Load Guardian/.env
ENV_FILE = GUARDIAN_DIR / ".env"
load_dotenv(ENV_FILE)

# Application settings
GUARDIAN_ENV = os.getenv("GUARDIAN_ENV", "development")
GUARDIAN_LOG_LEVEL = os.getenv("GUARDIAN_LOG_LEVEL", "INFO")

# Delta Exchange REST endpoint
DELTA_REST_BASE_URL = os.getenv(
    "DELTA_REST_BASE_URL",
    "https://api.india.delta.exchange"
).rstrip("/")

# Delta Exchange credentials
DELTA_API_KEY = os.getenv("DELTA_API_KEY", "")
DELTA_API_SECRET = os.getenv("DELTA_API_SECRET", "")

# Connection settings
DELTA_WS_RECONNECT_DELAY = int(
    os.getenv("DELTA_WS_RECONNECT_DELAY", "3")
)

DELTA_REST_TIMEOUT = int(
    os.getenv("DELTA_REST_TIMEOUT", "5")
)

# Safety settings
MAX_RETRY_ATTEMPTS = int(
    os.getenv("MAX_RETRY_ATTEMPTS", "5")
)

MARKET_DATA_STALE_SECONDS = float(
    os.getenv("MARKET_DATA_STALE_SECONDS", "2")
)
GUARDIAN_PRIVATE_WS_SYMBOL = os.getenv("GUARDIAN_PRIVATE_WS_SYMBOL", "").strip()
