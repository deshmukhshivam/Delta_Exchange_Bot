
import time
import app_state


def run_strategy():
    print("------------------------------------------")
    print("Test strategy started.")
    print("Monitoring selected option contracts...")

    previous_call = None
    previous_put = None

    while True:
        contracts = app_state.selected_contracts

        if contracts is None:
            print("Waiting for selected contracts...")

        else:
            call_symbol = contracts["call"]["symbol"]
            put_symbol = contracts["put"]["symbol"]

            if (
                call_symbol != previous_call
                or put_symbol != previous_put
            ):
                print("\n=== CONTRACT CHANGE DETECTED ===")
                print("Call symbol:", call_symbol)
                print("Put symbol:", put_symbol)
                print("Signal type: TEST ONLY - NO ORDER PLACED")
                print("------------------------------------------")

                previous_call = call_symbol
                previous_put = put_symbol

        time.sleep(60)
        
#Earlier basic version,prints OP every time .
# def run_strategy():
#     print("------------------------------------------")
#     print("Test strategy started.")
#     print("Entry signal interval: 1 minute")

#     while True:
#         # Read the latest shared contracts
#         contracts = app_state.selected_contracts

#         if contracts is None:
#             print("Waiting for selected contracts...")
#         else:
#             call_symbol = contracts["call"]["symbol"]
#             put_symbol = contracts["put"]["symbol"]

           
#             print("\n=== ENTRY SIGNAL ===")
#             print("Call symbol:", call_symbol)
#             print("Put symbol:", put_symbol)
#             print("Signal type: TEST ONLY - NO ORDER PLACED")
#             print("------------------------------------------")

#         time.sleep(60)


if __name__ == "__main__":
    run_strategy()
