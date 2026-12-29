import logging
from threading import Event, Thread

from app.config import CONSUMER_GROUP
from app.database import SessionLocal
from app.kafka.handlers import OrderCreatedHandler
from shared.events.consumer import EventConsumer
from shared.events.producer import EventProducer
from shared.events.topics import INVENTORY_RELEASE, ORDERS_CREATED

logger = logging.getLogger(__name__)


class InventoryWorker:
    """Runs the orders.created consumer on a background thread."""

    def __init__(self, bootstrap_servers: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._stop = Event()
        self._thread = Thread(target=self._run, name="inventory-consumer", daemon=True)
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
            [ORDERS_CREATED, INVENTORY_RELEASE],
            dead_letter_producer=producer,
        )
        handler = OrderCreatedHandler(SessionLocal, producer)
        try:
            while not self._stop.is_set():
                consumer.poll_once(handler)
        except Exception as exc:
            # Stop instead of moving past a failed message. The poison
            # message is copied to a dead-letter topic first. Phase 6.3
            # commits the original offset so the consumer can continue.
            self.error = str(exc)
            logger.exception("Inventory consumer stopped after a failure")
        finally:
            consumer.close()
            producer.close()
