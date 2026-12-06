import hashlib
import hmac
import time


def generate_signature(api_secret: str, message: str) -> str:
    """Generate Delta Exchange HMAC-SHA256 signature."""
    if not api_secret:
        raise ValueError("Delta API secret is missing.")

    return hmac.new(
        api_secret.encode("utf-8"),
        message.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def build_auth_headers(
    api_key: str,
    api_secret: str,
    method: str,
    path: str,
    query_string: str = "",
    body: str = "",
) -> dict:
    """Build authenticated Delta Exchange REST headers."""

    if not api_key or not api_secret:
        raise ValueError("Delta API credentials are not configured.")

    timestamp = str(int(time.time()))
    method = method.upper()

    signature_payload = (
        method + timestamp + path + query_string + body
    )

    signature = generate_signature(
        api_secret,
        signature_payload,
    )

    return {
        "api-key": api_key,
        "timestamp": timestamp,
        "signature": signature,
        "User-Agent": "guardian-python-client",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
