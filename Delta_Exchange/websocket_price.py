



import json
import websocket
from instruments import get_instrument
import threading
from strategy_test import run_strategy
import time
import math
import app_state

from datetime import datetime
from zoneinfo import ZoneInfo
ist_time = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%d-%m-%Y %H:%M:%S")

from options_chain import (
    OptionsChainFetcher,
    refresh_selected_contracts,
)
from expiry_selector import (
    get_available_expiries,
    select_expiry_date,
)

SELECTED_EXPIRY = None99
SELECTED_CONTRACTS = None

WEBSOCKET_URL = "wss://public-socket.india.delta.exchange"

options_fetcher = OptionsChainFetcher()


# ==============================
# LTP MOVEMENT COMPARISON
# ==============================

REFERENCE_LTP = None
MOVEMENT_THRESHOLD = 100


def check_ltp_movement(current_ltp):
    global REFERENCE_LTP

    current_ltp = float(current_ltp)

    if REFERENCE_LTP is None:
        REFERENCE_LTP = current_ltp
        print(f"Reference LTP initialized: {REFERENCE_LTP} | Time (IST): {ist_time}")
        return False

    movement = current_ltp - REFERENCE_LTP

    if movement >= MOVEMENT_THRESHOLD:
        print(f"UPWARD TRIGGER: {REFERENCE_LTP} -> {current_ltp}")
        return True

    if movement <= -MOVEMENT_THRESHOLD:
        print(f"DOWNWARD TRIGGER: {REFERENCE_LTP} -> {current_ltp}")
        return True

    return False


def reset_reference_ltp(current_ltp):
    global REFERENCE_LTP
    REFERENCE_LTP = float(current_ltp)
    print(f"Reference LTP reset to: {REFERENCE_LTP}")






def on_open(ws):
    print("Connected to Delta Exchange WebSocket")

    subscribe_message = {
        "type": "subscribe",
        "payload": {
            "channels": [
                {
                    "name": "ticker",
                    "symbols": [
                            get_instrument("BTC")["underlying_symbol"]
                        ],
                }
            ]
        },
    }

    ws.send(json.dumps(subscribe_message))
    print("Subscribed to BTCUSD ticker updates")
    print("------------------------------------------")



def on_message(ws, message):
    global SELECTED_CONTRACTS
    try:
        data = json.loads(message)

        if data.get("type") != "ticker":
            return

        # Updating the code (These 5 lines) as NUll value was printing
        # symbol = data.get("sy")
        # spot_price = data.get("sp")

        # if spot_price is None:
        #     return

        # current_ltp = float(spot_price)

        symbol = data.get("sy")
        spot_price = data.get("sp")

        # Ignore missing or invalid spot prices
        if spot_price is None:
            return

        try:
            current_ltp = float(spot_price)
        except (TypeError, ValueError):
            print("Ignoring invalid spot price:", repr(spot_price))
            return

        # Ignore zero, negative, NaN, or infinite prices
        if not math.isfinite(current_ltp) or current_ltp <= 0:
            print("Ignoring invalid spot price:", repr(spot_price))
            return

        # print(f"{symbol} Spot Price: {current_ltp}")
        
        print(f"{symbol} Spot Price: {current_ltp} | Time (IST): {datetime.now(ZoneInfo('Asia/Kolkata')).strftime('%d-%m-%Y %H:%M:%S')}")

        
        
        if check_ltp_movement(current_ltp):
            print("LTP movement threshold reached.")

            try:
                updated_contracts = refresh_selected_contracts(
                    SELECTED_EXPIRY,
                    itm_points=300,
                )

                # SELECTED_CONTRACTS = updated_contracts
                
                app_state.selected_contracts = updated_contracts
                print("=== APP STATE UPDATED ===")
                print("Expiry:", app_state.selected_expiry)
                print("Call:", app_state.selected_contracts["call"]["symbol"])
                print("Put:", app_state.selected_contracts["put"]["symbol"])
                SELECTED_CONTRACTS = app_state.selected_contracts

                print("Option contracts refreshed successfully.")
                print("Expiry:", SELECTED_EXPIRY)
                print("New Call:", SELECTED_CONTRACTS["call"]["symbol"])
                print("New Put:", SELECTED_CONTRACTS["put"]["symbol"])

                reset_reference_ltp(current_ltp)

            except Exception as exc:
                print("Option refresh failed:", exc)
                print("Reference LTP unchanged; waiting for another trigger.")


    except (json.JSONDecodeError, ValueError) as exc:
        print("Message processing error:", exc)



def on_error(ws, error):
    print("WebSocket error:", error)


def on_close(ws, close_status_code, close_msg):
    print("WebSocket closed:", close_status_code, close_msg)


# if __name__ == "__main__":
#     ws = websocket.WebSocketApp(
#         WEBSOCKET_URL,
#         on_open=on_open,
#         on_message=on_message,
#         on_error=on_error,
#         on_close=on_close,
#     )

#     ws.run_forever()
if __name__ == "__main__":
    try:
        expiries = get_available_expiries()

        # SELECTED_EXPIRY = select_expiry_date(
        #     expiries,
        #     days_forward=7,
        # )
        
        #This stores the selected expiry in the shared state while keeping your existing SELECTED_EXPIRY variable working for now.
        
        app_state.selected_expiry = select_expiry_date(
            expiries,
            days_forward=7,
        )

        SELECTED_EXPIRY = app_state.selected_expiry
        print("******************************************")
        print("Selected expiry:", SELECTED_EXPIRY)

        # SELECTED_CONTRACTS = refresh_selected_contracts(
        #     SELECTED_EXPIRY,
        #     itm_points=300,
        # )
        
        
        app_state.selected_contracts = refresh_selected_contracts(
            app_state.selected_expiry,
            itm_points=300,
        )

        SELECTED_CONTRACTS = app_state.selected_contracts
        print("Initial Call:", SELECTED_CONTRACTS["call"]["symbol"])
        print("Initial Put:", SELECTED_CONTRACTS["put"]["symbol"])

    except Exception as exc:
        print("Startup initialization failed:", exc)
        raise

    
strategy_thread = threading.Thread(
    target=run_strategy,
    daemon=True,
)
strategy_thread.start()

while True:
    print("Connecting to Delta Exchange WebSocket...")

    ws = websocket.WebSocketApp(
        WEBSOCKET_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    ws.run_forever()

    print("WebSocket disconnected. Retrying in 5 seconds...")
    time.sleep(5)








#Working code but no re connect websocket logic.
# ws = websocket.WebSocketApp(
#         WEBSOCKET_URL,
#         on_open=on_open,
#         on_message=on_message,
#         on_error=on_error,
#         on_close=on_close,
#     )

#     # ws.run_forever()
    
#     strategy_thread = threading.Thread(
#     target=run_strategy,
#     daemon=True,
# )
# strategy_thread.start()

# ws.run_forever()










#No thread code.
    # while True:
    #     try:
    #         ws = websocket.WebSocketApp(
    #             WEBSOCKET_URL,
    #             on_open=on_open,
    #             on_message=on_message,
    #             on_error=on_error,
    #             on_close=on_close,
    #         )

    #         ws.run_forever()

    #     except Exception as exc:
    #         print("WebSocket connection failed:", exc)

    #     print("Reconnecting in 5 seconds...")
    #     time.sleep(5)
