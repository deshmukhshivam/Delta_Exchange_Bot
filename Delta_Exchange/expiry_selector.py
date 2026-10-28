
from datetime import date, datetime, timedelta
from client import DeltaClient


def select_expiry_date(available_expiries, days_forward=7):
    """
    Select an expiry using the configured target-date rules.

    Rules:
    1. Target date = today + days_forward.
    2. If target date is an available expiry, select it.
    3. If today is itself an expiry, skip today's expiry.
    4. Otherwise, select the nearest expiry before the target.
    5. If none exists before the target, select the next expiry after it.
    """

    if not available_expiries:
        raise ValueError("No available expiry dates were provided.")

    today = date.today()
    target_date = today + timedelta(days=days_forward)

    parsed_expiries = set()

    for expiry in available_expiries:
        if isinstance(expiry, datetime):
            parsed_expiries.add(expiry.date())
        elif isinstance(expiry, date):
            parsed_expiries.add(expiry)
        else:
            parsed_expiries.add(
                datetime.strptime(expiry, "%d-%m-%Y").date()
            )

    # Ignore expired contracts.
    future_expiries = sorted(
        expiry for expiry in parsed_expiries
        if expiry >= today
    )

    if not future_expiries:
        raise ValueError("No current or future expiries are available.")

    # If today is an expiry date, skip it.
    if today in parsed_expiries:
        future_expiries = [
            expiry for expiry in future_expiries
            if expiry > today
        ]

        if not future_expiries:
            raise ValueError("No upcoming expiry remains after today's expiry.")

    # Prefer an exact match for the target date.
    if target_date in future_expiries:
        return target_date.strftime("%d-%m-%Y")

    # Otherwise, use the nearest expiry before the target date.
    earlier_expiries = [
        expiry for expiry in future_expiries
        if expiry < target_date
    ]

    if earlier_expiries:
        return max(earlier_expiries).strftime("%d-%m-%Y")

    # If none exists before the target, use the next one after it.
    later_expiries = [
        expiry for expiry in future_expiries
        if expiry > target_date
    ]

    if later_expiries:
        return min(later_expiries).strftime("%d-%m-%Y")

    raise ValueError("Could not select a suitable expiry date.")


def get_available_expiries():
    client = DeltaClient()

    response = client.request(
        method="GET",
        path="/v2/tickers",
        params={
            "contract_types": "call_options,put_options",
            "underlying_asset_symbols": "BTC",
        },
        authenticated=False,
    )

    if not response.get("success"):
        raise RuntimeError(
            f"Failed to fetch option tickers: {response}"
        )

    tickers = response.get("result") or []
    # print("Tickers received:", len(tickers))

    # if tickers:
        # print("First ticker fields:", list(tickers[0].keys()))
        # print("First ticker sample:", tickers[0])

    expiries = set()

    
    for ticker in tickers:
        symbol = ticker.get("symbol", "")

        # Option symbols end with the expiry in DDMMYY format.
        parts = symbol.split("-")

        if len(parts) < 4:
            continue

        expiry_text = parts[-1]

        try:
            expiry_date = datetime.strptime(
                expiry_text, "%d%m%y"
            ).date()

            expiries.add(expiry_date.strftime("%d-%m-%Y"))

        except ValueError:
            continue


    if not expiries:
        raise ValueError(
            "No expiry dates found in the returned BTC option tickers."
        )

    return sorted(expiries)





if __name__ == "__main__":
    try:
        expiries = get_available_expiries()

        print("Available BTC option expiries:")
        for expiry in expiries:
            print(expiry)

        selected_expiry = select_expiry_date(
            expiries,
            days_forward=7,
        )

        print("\nToday's date:", date.today())
        print("Target date:", date.today() + timedelta(days=7))
        print("Selected expiry:", selected_expiry)

    except Exception as exc:
        print("Expiry selection failed:", exc)


