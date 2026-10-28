
from client import DeltaClient


def main():
    client = DeltaClient()

    try:
        print("Fetching BTC positions...")

        response = client.request(
            method="GET",
            path="/v2/positions",
            params={"product_id": 27},
            authenticated=True
        )

        if not response.get("success"):
            print("API request was unsuccessful.")
            print(response)
            return

        position = response.get("result", {})

        print("\nPositions API request successful!")
        print("Product ID: 27")
        print("Position size:", position.get("size", 0))
        print("Entry price:", position.get("entry_price"))

        if position.get("size", 0) == 0:
            print("Status: No open position for this product.")
        else:
            print("Status: Position exists.")

    except Exception as exc:
        print("Positions request failed.")
        print(type(exc).__name__, exc)


if __name__ == "__main__":
    main()
