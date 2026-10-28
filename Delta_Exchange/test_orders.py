
from client import DeltaClient


def main():
    client = DeltaClient()

    try:
        print("Fetching BTC orders...")

        response = client.request(
            method="GET",
            path="/v2/orders",
            params={"product_id": 27},
            authenticated=True
        )

        if not response.get("success"):
            print("Orders API request was unsuccessful.")
            print(response)
            return

        result = response.get("result", [])

        print("\nOrders API request successful!")
        print("Response data:")

        if isinstance(result, list):
            if not result:
                print("No orders returned.")
            else:
                for order in result:
                    if isinstance(order, dict):
                        print("-" * 30)
                        print("Order ID:", order.get("id"))
                        print("Product ID:", order.get("product_id"))
                        print("Side:", order.get("side"))
                        print("Size:", order.get("size"))
                        print("State:", order.get("state"))
        elif isinstance(result, dict):
            print("Order data:", result)
        else:
            print("Unexpected response format:", repr(result))

    except Exception as exc:
        print("Orders request failed.")
        print(type(exc).__name__, exc)


if __name__ == "__main__":
    main()
