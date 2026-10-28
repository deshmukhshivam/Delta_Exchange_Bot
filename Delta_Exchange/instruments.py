
# INSTRUMENTS = {
#     "BTC": {
#         "name": "Bitcoin",
#         "underlying_symbol": "BTCUSD",
#         "product_id": 27,
#     },
#     "ETH": {
#         "name": "Ethereum",
#         "underlying_symbol": "ETHUSD",
#         "product_id": None,
#     },
#     "GOLD": {
#         "name": "Gold",
#         "underlying_symbol": None,
#         "product_id": None,
#     },
# }



# def get_instrument(symbol):
#     symbol = symbol.upper()

#     if symbol not in INSTRUMENTS:
#         raise ValueError(f"Unknown instrument: {symbol}")

#     return INSTRUMENTS[symbol]









INSTRUMENTS = {
    "BTC": {
        "name": "Bitcoin",
        "underlying_symbol": "BTCUSD",
        "product_id": 27,
        "contract_type": "perpetual_futures",
    },
    "ETH": {
        "name": "Ethereum",
        "underlying_symbol": "ETHUSD",
        "product_id": 3136,
        "contract_type": "perpetual_futures",
    },
    
    "GOLD": {
        "name": "Gold",
        "underlying_symbol": "XAUTUSD",
        "product_id": None,
        "contract_type": None,
    },

}


def get_instrument(symbol):
    symbol = symbol.upper()

    if symbol not in INSTRUMENTS:
        raise ValueError(f"Unknown instrument: {symbol}")

    return INSTRUMENTS[symbol]
