
from client import DeltaClient


def main():
    client = DeltaClient()

    try:
        print("Connecting to Delta Exchange...")

        response = client.request(
            method="GET",
            path="/v2/wallet/balances",
            authenticated=True
        )

        if not response.get("success"):
            print("API returned an unsuccessful response.")
            return

        print("\nConnection successful!")
        print("\nWallet Balances")
        print("-" * 35)

        for asset in response.get("result", []):
            symbol = asset.get("asset_symbol", "Unknown")
            balance = asset.get("balance", "0")
            available = asset.get("available_balance", "0")

            if float(balance) != 0 or float(available) != 0:
                print(f"Asset: {symbol}")
                print(f"Balance: {balance}")
                print(f"Available: {available}")
                print("-" * 35)

    except Exception as exc:
        print("API request failed.")
        print(type(exc).__name__, exc)


if __name__ == "__main__":
    main()
