import aiohttp

from Guardian.app.config import (
    DELTA_API_KEY,
    DELTA_API_SECRET,
    DELTA_REST_BASE_URL,
    DELTA_REST_TIMEOUT,
)
from Guardian.app.exchange.auth import build_auth_headers


class DeltaReadOnlyClient:
    """
    Read-only Delta Exchange India API client.

    This client deliberately exposes no order placement,
    modification, or cancellation methods.
    """

    POSITIONS_PATH = "/v2/positions/margined"

    def __init__(self):
        if not DELTA_API_KEY or not DELTA_API_SECRET:
            raise ValueError(
                "Guardian Delta API credentials are not configured."
            )

        self.base_url = DELTA_REST_BASE_URL
        self.timeout = aiohttp.ClientTimeout(
            total=DELTA_REST_TIMEOUT
        )

    async def get_margined_positions(self) -> dict:
        """Fetch all account margined positions (read-only GET)."""

        path = self.POSITIONS_PATH

        headers = build_auth_headers(
            api_key=DELTA_API_KEY,
            api_secret=DELTA_API_SECRET,
            method="GET",
            path=path,
        )

        url = self.base_url + path

        async with aiohttp.ClientSession(
            timeout=self.timeout
        ) as session:
            async with session.get(
                url,
                headers=headers,
            ) as response:

                response.raise_for_status()

                try:
                    data = await response.json(content_type=None)
                except (ValueError, aiohttp.ContentTypeError) as exc:
                    raise RuntimeError(
                        "Delta Exchange returned an invalid JSON response."
                    ) from exc

        if not isinstance(data, dict):
            raise RuntimeError(
                "Unexpected Delta Exchange response format."
            )

        return data

    async def get_realtime_positions(self, product_id: int = 27) -> dict:
        """Fetch real-time positions for a specific product (read-only GET)."""

        path = "/v2/positions"
        query_string = f"?product_id={product_id}"

        headers = build_auth_headers(
            api_key=DELTA_API_KEY,
            api_secret=DELTA_API_SECRET,
            method="GET",
            path=path,
            query_string=query_string,
        )

        url = self.base_url + path + query_string

        async with aiohttp.ClientSession(
            timeout=self.timeout
        ) as session:
            async with session.get(
                url,
                headers=headers,
            ) as response:

                response.raise_for_status()

                try:
                    data = await response.json(content_type=None)
                except (ValueError, aiohttp.ContentTypeError) as exc:
                    raise RuntimeError(
                        "Delta Exchange returned an invalid JSON response."
                    ) from exc

        if not isinstance(data, dict):
            raise RuntimeError(
                "Unexpected Delta Exchange response format."
            )

        return data


    async def get_active_orders(
        self,
        product_id: int = 27,
        state: str = "open",
    ) -> dict:
        """Fetch active or pending orders (read-only GET)."""

        if state not in ("open", "pending"):
            raise ValueError("State must be 'open' or 'pending'.")

        path = "/v2/orders"
        query_string = f"?product_id={product_id}&state={state}"

        headers = build_auth_headers(
            api_key=DELTA_API_KEY,
            api_secret=DELTA_API_SECRET,
            method="GET",
            path=path,
            query_string=query_string,
        )

        url = self.base_url + path + query_string

        async with aiohttp.ClientSession(
            timeout=self.timeout
        ) as session:
            async with session.get(
                url,
                headers=headers,
            ) as response:

                response.raise_for_status()

                try:
                    data = await response.json(content_type=None)
                except (ValueError, aiohttp.ContentTypeError) as exc:
                    raise RuntimeError(
                        "Delta Exchange returned an invalid JSON response."
                    ) from exc

        if not isinstance(data, dict):
            raise RuntimeError(
                "Unexpected Delta Exchange response format."
            )

        return data


    async def get_btc_underlying_positions(self) -> dict:
        """Fetch real-time positions across all BTC contracts."""

        path = "/v2/positions"
        query_string = "?underlying_asset_symbol=BTC"

        headers = build_auth_headers(
            api_key=DELTA_API_KEY,
            api_secret=DELTA_API_SECRET,
            method="GET",
            path=path,
            query_string=query_string,
        )

        url = self.base_url + path + query_string

        async with aiohttp.ClientSession(
            timeout=self.timeout
        ) as session:
            async with session.get(
                url,
                headers=headers,
            ) as response:

                response.raise_for_status()

                try:
                    data = await response.json(content_type=None)
                except (ValueError, aiohttp.ContentTypeError) as exc:
                    raise RuntimeError(
                        "Delta Exchange returned an invalid JSON response."
                    ) from exc

        if not isinstance(data, dict):
            raise RuntimeError(
                "Unexpected Delta Exchange response format."
            )

        return data


    async def get_all_active_orders(self) -> dict:
        """Fetch open and pending orders across all products (read-only GET)."""

        path = "/v2/orders"
        query_string = "?states=open,pending"

        headers = build_auth_headers(
            api_key=DELTA_API_KEY,
            api_secret=DELTA_API_SECRET,
            method="GET",
            path=path,
            query_string=query_string,
        )

        url = self.base_url + path + query_string

        async with aiohttp.ClientSession(
            timeout=self.timeout
        ) as session:
            async with session.get(
                url,
                headers=headers,
            ) as response:

                response.raise_for_status()

                try:
                    data = await response.json(content_type=None)
                except (ValueError, aiohttp.ContentTypeError) as exc:
                    raise RuntimeError(
                        "Delta Exchange returned an invalid JSON response."
                    ) from exc

        if not isinstance(data, dict):
            raise RuntimeError(
                "Unexpected Delta Exchange response format."
            )

        return data
