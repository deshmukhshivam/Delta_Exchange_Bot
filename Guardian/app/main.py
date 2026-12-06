
import asyncio
import logging
import signal
from datetime import datetime, timezone

from Guardian.app.config import GUARDIAN_ENV, GUARDIAN_LOG_LEVEL
from Guardian.app.communication.logging_config import setup_logging


logger: logging.Logger = setup_logging(GUARDIAN_LOG_LEVEL)

SHUTDOWN_EVENT = asyncio.Event()


def request_shutdown() -> None:
    """Request a graceful Guardian shutdown."""
    logger.info("Shutdown signal received.")
    SHUTDOWN_EVENT.set()


async def health_monitor() -> None:
    """
    Periodic internal health monitoring.

    This initial version does not connect to the exchange
    or execute trading operations.
    """

    logger.info("Guardian health monitor started.")

    while not SHUTDOWN_EVENT.is_set():

        current_time = datetime.now(timezone.utc).isoformat()

        logger.info(
            "GUARDIAN_HEALTH | status=HEALTHY | "
            "mode=MONITORING_ONLY | utc=%s",
            current_time,
        )

        try:
            await asyncio.wait_for(
                SHUTDOWN_EVENT.wait(),
                timeout=30,
            )
        except asyncio.TimeoutError:
            continue

    logger.info("Guardian health monitor stopped.")


async def main() -> None:

    logger.info("=" * 60)
    logger.info("GUARDIAN STARTING")
    logger.info("Environment: %s", GUARDIAN_ENV)
    logger.info("Trading execution: DISABLED")
    logger.info("=" * 60)

    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_shutdown)
        except NotImplementedError:
            logger.warning(
                "Signal handler unavailable for %s", sig
            )

    monitor_task = asyncio.create_task(health_monitor())

    try:
        await SHUTDOWN_EVENT.wait()

    finally:
        logger.info("Guardian shutdown initiated.")

        SHUTDOWN_EVENT.set()

        try:
            await asyncio.wait_for(
                monitor_task,
                timeout=10,
            )
        except asyncio.TimeoutError:
            logger.warning("Health monitor shutdown timed out.")
            monitor_task.cancel()
            await asyncio.gather(
                monitor_task,
                return_exceptions=True,
            )

        logger.info("GUARDIAN STOPPED")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Guardian interrupted by keyboard.")
