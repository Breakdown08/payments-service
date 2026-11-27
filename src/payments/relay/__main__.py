import asyncio

from payments.config import Settings
from payments.logging import configure_logging
from payments.relay import run_relay

if __name__ == "__main__":
    configure_logging()
    asyncio.run(run_relay(Settings()))
