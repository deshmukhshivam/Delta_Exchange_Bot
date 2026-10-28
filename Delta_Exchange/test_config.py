
from config import settings

print("API Key loaded:", bool(settings.DELTA_API_KEY))
print("API Secret loaded:", bool(settings.DELTA_API_SECRET))
print("Base URL:", settings.BASE_URL)
