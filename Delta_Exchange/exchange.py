from core import DeltaClient


class Account:

    def __init__(self, client):
        self.client = client

    def get_wallet_balances(self):

        return self.client.request(
            method="GET",
            path="/v2/wallet/balances",
            authenticated=True
        )

    def get_positions(self):

        return self.client.request(
            method="GET",
            path="/v2/positions/margined",
            authenticated=True
        )