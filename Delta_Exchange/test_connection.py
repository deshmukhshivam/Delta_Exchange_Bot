
from client import DeltaClient

def main():
    try:
        client = DeltaClient()
        print("Client initialized successfully.")
        print("Base URL:", client.base_url)
        print("Authentication object:", type(client.auth).__name__)

    except Exception as exc:
        print("Client initialization failed.")
        print(type(exc).__name__ + ":", exc)


if __name__ == "__main__":
    main()
