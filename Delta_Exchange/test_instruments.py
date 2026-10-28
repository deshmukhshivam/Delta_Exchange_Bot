
from instruments import get_instrument


def main():
    for symbol in ["BTC", "ETH", "GOLD"]:
        instrument = get_instrument(symbol)

        print(f"\n{instrument['name']}")
        print("Symbol:", instrument["underlying_symbol"])
        print("Product ID:", instrument["product_id"])


if __name__ == "__main__":
    main()
