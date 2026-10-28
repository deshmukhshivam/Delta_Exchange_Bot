from client import DeltaClient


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


# Create your client (use your existing client initialization)
client = DeltaClient()  # Add required credentials/configuration if needed

account = Account(client)

# Print wallet balances
print("Wallet Balances:")
print(account.get_wallet_balances())

# Print positions
print("\nMargined Positions:")
print(account.get_positions())