import hashlib
import hmac
import time


class DeltaAuth:

    def __init__(self, api_key, api_secret):
        self.api_key = api_key
        self.api_secret = api_secret

    def generate_signature(
        self,
        method,
        timestamp,
        path,
        query_string="",
        body=""
    ):

        signature_data = (
            method
            + timestamp
            + path
            + query_string
            + body
        )

        return hmac.new(
            self.api_secret.encode("utf-8"),
            signature_data.encode("utf-8"),
            hashlib.sha256
        ).hexdigest()

    def headers(
        self,
        method,
        path,
        query_string="",
        body=""
    ):

        timestamp = str(int(time.time()))

        signature = self.generate_signature(
            method=method,
            timestamp=timestamp,
            path=path,
            query_string=query_string,
            body=body
        )

        return {
            "api-key": self.api_key,
            "signature": signature,
            "timestamp": timestamp,
            "User-Agent": "delta-python-bot",
            "Content-Type": "application/json",
            "Accept": "application/json"
        }