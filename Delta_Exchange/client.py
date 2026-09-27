import json
import requests

from core import DeltaAuth
from config import settings


class DeltaClient:

    def __init__(self):

        self.base_url = settings.BASE_URL

        self.auth = DeltaAuth(
            settings.DELTA_API_KEY,
            settings.DELTA_API_SECRET
        )

        self.session = requests.Session()

        self.session.headers.update({
            "Accept": "application/json",
            "User-Agent": "delta-python-bot"
        })

    def request(
        self,
        method,
        path,
        params=None,
        payload=None,
        authenticated=False
    ):

        method = method.upper()

        params = params or {}

        # Build query string exactly as required for signing
        query_string = ""

        if params:
            query_string = "?" + "&".join(
                f"{key}={value}"
                for key, value in params.items()
            )

        body = ""

        if payload is not None:
            body = json.dumps(
                payload,
                separators=(",", ":")
            )

        if authenticated:

            headers = self.auth.headers(
                method=method,
                path=path,
                query_string=query_string,
                body=body
            )

        else:

            headers = {
                "Accept": "application/json",
                "User-Agent": "delta-python-bot"
            }

        url = self.base_url + path

        try:

            response = self.session.request(
                method=method,
                url=url,
                params=params,
                data=body,
                headers=headers,
                timeout=(3, 27)
            )

            response.raise_for_status()

            return response.json()

        except requests.RequestException as exc:

            print(f"HTTP error: {exc}")

            if hasattr(exc, "response") and exc.response is not None:
                print(exc.response.text)

            raise