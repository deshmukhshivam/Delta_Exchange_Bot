
# from client import DeltaClient
# from instruments import get_instrument
# from collections import Counter


# class OptionsChainFetcher:
#     def __init__(self):
#         self.client = DeltaClient()

#     def get_option_chain(self, expiry_date):
#         instrument = get_instrument("BTC")
#         underlying = instrument["underlying_symbol"].replace("USD", "")

#         params = {
#             "contract_types": "call_options,put_options",
#             "underlying_asset_symbols": underlying,
#             "expiry_date": expiry_date,
#         }

#         response = self.client.request(
#             method="GET",
#             path="/v2/tickers",
#             params=params,
#             authenticated=False,
#         )

#         if not response.get("success"):
#             raise RuntimeError(
#                 f"Options-chain request failed: {response}"
#             )

#         return response.get("result") or []

#     def select_itm_contracts(self, contracts, itm_points=300):
#         if not contracts:
#             raise ValueError("No option contracts received.")

#         spot = float(contracts[0]["spot_price"])

#         calls = [
#             c for c in contracts
#             if c.get("contract_type") == "call_options"
#         ]

#         puts = [
#             c for c in contracts
#             if c.get("contract_type") == "put_options"
#         ]

#         if not calls or not puts:
#             raise ValueError("Both Call and Put contracts are required.")

#         # Calls are ITM when strike is below spot.
#         call_target = spot - itm_points
#         itm_calls = [
#             c for c in calls
#             if float(c["strike_price"]) <= call_target
#         ]

#         # Puts are ITM when strike is above spot.
#         put_target = spot + itm_points
#         itm_puts = [
#             c for c in puts
#             if float(c["strike_price"]) >= put_target
#         ]

#         if not itm_calls:
#             raise ValueError("No Call contract meets the ITM target.")

#         if not itm_puts:
#             raise ValueError("No Put contract meets the ITM target.")

#         selected_call = min(
#             itm_calls,
#             key=lambda c: abs(
#                 float(c["strike_price"]) - call_target
#             )
#         )

#         selected_put = min(
#             itm_puts,
#             key=lambda c: abs(
#                 float(c["strike_price"]) - put_target
#             )
#         )

#         return {
#             "underlying": "BTC",
#             "spot_price": spot,
#             "itm_points": itm_points,
#             "call": selected_call,
#             "put": selected_put,
#         }
        
# def refresh_selected_contracts(expiry_date, itm_points=300):
#     fetcher = OptionsChainFetcher()

#     contracts = fetcher.get_option_chain(expiry_date)

#     selected = fetcher.select_itm_contracts(
#         contracts,
#         itm_points=itm_points,
#     )

#     return selected

# if __name__ == "__main__":
#     fetcher = OptionsChainFetcher()

#     # Temporary test date; we'll automate expiry selection later.
#     expiry_date = input("Enter expiry date (DD-MM-YYYY): ").strip()

#     try:
#         contracts = fetcher.get_option_chain(expiry_date)
#         selected = fetcher.select_itm_contracts(
#             contracts,
#             itm_points=300,
#         )

#         print("\n=== SELECTED ITM CONTRACTS ===")
#         print(f"Underlying: {selected['underlying']}")
#         print(f"Spot price: {selected['spot_price']}")
#         print(f"ITM target: {selected['itm_points']} points")

#         call = selected["call"]
#         put = selected["put"]

#         print("\nCALL")
#         print(f"Symbol: {call['symbol']}")
#         print(f"Strike: {call['strike_price']}")
#         print(f"Product ID: {call['product_id']}")
#         print(
#             "Actual ITM points:",
#             float(selected["spot_price"]) - float(call["strike_price"]),
#         )

#         print("\nPUT")
#         print(f"Symbol: {put['symbol']}")
#         print(f"Strike: {put['strike_price']}")
#         print(f"Product ID: {put['product_id']}")
#         print(
#             "Actual ITM points:",
#             float(put["strike_price"]) - float(selected["spot_price"]),
#         )
#         print("Underlying: BTC")
#         print("Expiry requested:", expiry_date)
#         print("Contracts received:", len(contracts))

#         # Count the available contract types.
#         contract_counts = Counter(
#             contract.get("contract_type", "unknown")
#             for contract in contracts
#         )

#         print("\nContract type summary:")
#         for contract_type, count in contract_counts.items():
#             print(f"{contract_type}: {count}")

#         # Display available strikes for Calls and Puts.
#         # for contract_type in ("call_options", "put_options"):
#         #     matching_contracts = [
#         #         contract
#         #         for contract in contracts
#         #         if contract.get("contract_type") == contract_type
#         #     ]

#         #     matching_contracts.sort(
#         #         key=lambda contract: float(contract["strike_price"])
#         #     )

#         #     print(f"\n{contract_type.upper()} strikes:")

#         #     for contract in matching_contracts:
#         #         print(
#         #             f"Symbol: {contract.get('symbol')} | "
#         #             f"Strike: {contract.get('strike_price')} | "
#         #             f"Spot: {contract.get('spot_price')} | "
#         #             f"Product ID: {contract.get('product_id')}"
#         #         )

#     except Exception as exc:
#         print("Options-chain fetch failed:", exc)



#Above code is made earlier,working but not required.It has manual expiry selection

















from client import DeltaClient
from instruments import get_instrument
from collections import Counter
from expiry_selector import (
    get_available_expiries,
    select_expiry_date,
)


class OptionsChainFetcher:
    def __init__(self):
        self.client = DeltaClient()

    def get_option_chain(self, expiry_date):
        instrument = get_instrument("BTC")
        underlying = instrument["underlying_symbol"].replace("USD", "")

        params = {
            "contract_types": "call_options,put_options",
            "underlying_asset_symbols": underlying,
            "expiry_date": expiry_date,
        }

        response = self.client.request(
            method="GET",
            path="/v2/tickers",
            params=params,
            authenticated=False,
        )

        if not response.get("success"):
            raise RuntimeError(
                f"Options-chain request failed: {response}"
            )

        return response.get("result") or []

    def select_itm_contracts(self, contracts, itm_points=300):
        if not contracts:
            raise ValueError("No option contracts received.")

        spot = float(contracts[0]["spot_price"])

        calls = [
            c for c in contracts
            if c.get("contract_type") == "call_options"
        ]

        puts = [
            c for c in contracts
            if c.get("contract_type") == "put_options"
        ]

        if not calls or not puts:
            raise ValueError("Both Call and Put contracts are required.")

        # Calls are ITM when strike is below spot.
        call_target = spot - itm_points
        itm_calls = [
            c for c in calls
            if float(c["strike_price"]) <= call_target
        ]

        # Puts are ITM when strike is above spot.
        put_target = spot + itm_points
        itm_puts = [
            c for c in puts
            if float(c["strike_price"]) >= put_target
        ]

        if not itm_calls:
            raise ValueError("No Call contract meets the ITM target.")

        if not itm_puts:
            raise ValueError("No Put contract meets the ITM target.")

        selected_call = min(
            itm_calls,
            key=lambda c: abs(
                float(c["strike_price"]) - call_target
            )
        )

        selected_put = min(
            itm_puts,
            key=lambda c: abs(
                float(c["strike_price"]) - put_target
            )
        )

        return {
            "underlying": "BTC",
            "spot_price": spot,
            "itm_points": itm_points,
            "call": selected_call,
            "put": selected_put,
        }
        
def refresh_selected_contracts(expiry_date, itm_points=300):
    fetcher = OptionsChainFetcher()

    contracts = fetcher.get_option_chain(expiry_date)

    selected = fetcher.select_itm_contracts(
        contracts,
        itm_points=itm_points,
    )

    return selected

if __name__ == "__main__":
    fetcher = OptionsChainFetcher()

    expiries = get_available_expiries()

    expiry_date = select_expiry_date(
        expiries,
        days_forward=7,
    )

    print("Available expiries:", expiries)
    print("Automatically selected expiry:", expiry_date)

    try:
        contracts = fetcher.get_option_chain(expiry_date)
        selected = fetcher.select_itm_contracts(
            contracts,
            itm_points=300,
        )

        print("\n=== SELECTED ITM CONTRACTS ===")
        print(f"Underlying: {selected['underlying']}")
        print(f"Spot price: {selected['spot_price']}")
        print(f"ITM target: {selected['itm_points']} points")

        call = selected["call"]
        put = selected["put"]

        print("\nCALL")
        print(f"Symbol: {call['symbol']}")
        print(f"Strike: {call['strike_price']}")
        print(f"Product ID: {call['product_id']}")
        print(
            "Actual ITM points:",
            float(selected["spot_price"]) - float(call["strike_price"]),
        )

        print("\nPUT")
        print(f"Symbol: {put['symbol']}")
        print(f"Strike: {put['strike_price']}")
        print(f"Product ID: {put['product_id']}")
        print(
            "Actual ITM points:",
            float(put["strike_price"]) - float(selected["spot_price"]),
        )
        print("Underlying: BTC")
        print("Expiry requested:", expiry_date)
        print("Contracts received:", len(contracts))

        # Count the available contract types.
        contract_counts = Counter(
            contract.get("contract_type", "unknown")
            for contract in contracts
        )

        print("\nContract type summary:")
        for contract_type, count in contract_counts.items():
            print(f"{contract_type}: {count}")

        # Display available strikes for Calls and Puts.
        # for contract_type in ("call_options", "put_options"):
        #     matching_contracts = [
        #         contract
        #         for contract in contracts
        #         if contract.get("contract_type") == contract_type
        #     ]

        #     matching_contracts.sort(
        #         key=lambda contract: float(contract["strike_price"])
        #     )

        #     print(f"\n{contract_type.upper()} strikes:")

        #     for contract in matching_contracts:
        #         print(
        #             f"Symbol: {contract.get('symbol')} | "
        #             f"Strike: {contract.get('strike_price')} | "
        #             f"Spot: {contract.get('spot_price')} | "
        #             f"Product ID: {contract.get('product_id')}"
        #         )

    except Exception as exc:
        print("Options-chain fetch failed:", exc)
