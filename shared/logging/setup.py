import logging
import os


def configure_logging(component: str, level: str | None = None) -> None:
    logging.basicConfig(
        level=(level or os.getenv("LOG_LEVEL", "INFO")).upper(),
        format=f"%(asctime)s %(levelname)s [{component}] %(name)s: %(message)s",
    )
