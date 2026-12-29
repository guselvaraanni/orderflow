import logging
from threading import Event, Thread

from app.database import SessionLocal
from app.kafka.handlers import OrderResultHandler
from app.kafka.publisher import get_publisher
from shared.events.consumer import EventConsumer
from shared.events.producer import EventProducer
from shared.events.topics import (
    INVENTORY_REJECTED,
    INVENTORY_RESERVED,
    PAYMENTS_COMPLETED,
    PAYMENTS_FAILED,
)

CONSUMER_GROUP = "order-service"
logger = logging.getLogger(__name__)


class OrderWorker:
    """Runs the order status consumer on a background thread."""

    def __init__(self, bootstrap_servers: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._stop = Event()
        self._thread = Thread(target=self._run, name="order-consumer", daemon=True)
        self.error: str | None = None

    @property
    def running(self) -> bool:
        return self._thread.is_alive()

    def start(self) -> None:
        self._thread.start()

    def stop(self, timeout: float = 15.0) -> None:
        self._stop.set()
        self._thread.join(timeout)

    def _run(self) -> None:
        producer = EventProducer(self._bootstrap_servers, client_id=CONSUMER_GROUP)
        consumer = EventConsumer(
            self._bootstrap_servers,
            CONSUMER_GROUP,
            [
                INVENTORY_RESERVED,
                INVENTORY_REJECTED,
                PAYMENTS_COMPLETED,
                PAYMENTS_FAILED,
            ],
            dead_letter_producer=producer,
        )
        handler = OrderResultHandler(SessionLocal, get_publisher())
        try:
            while not self._stop.is_set():
                consumer.poll_once(handler)
        except Exception as exc:
            self.error = str(exc)
            logger.exception("Order consumer stopped after a failure")
        finally:
            consumer.close()
            producer.close()
