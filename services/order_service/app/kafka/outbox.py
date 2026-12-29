import logging
from datetime import UTC, datetime
from threading import Event, Thread

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.database import SessionLocal
from app.kafka.publisher import Publisher, get_publisher
from app.models import OutboxEvent
from shared.events.envelope import EventEnvelope
from shared.events.producer import PublishError

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 1.0
BATCH_SIZE = 50


def publish_row(publisher: Publisher, db: Session, row: OutboxEvent) -> None:
    event = EventEnvelope.model_validate(row.payload)
    publisher.publish(row.event_type, event, key=row.message_key)
    row.published_at = datetime.now(UTC)
    db.commit()


def publish_unpublished_events(
    db: Session, publisher: Publisher, limit: int = BATCH_SIZE
) -> int:
    """Send unpublished outbox rows and return how many Kafka accepted."""
    rows = list(
        db.scalars(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.id)
            .limit(limit)
        )
    )
    published = 0
    for row in rows:
        try:
            publish_row(publisher, db, row)
        except PublishError as exc:
            logger.error(
                "Could not publish outbox event_id=%s: %s", row.event_id, exc
            )
            break
        published += 1
        logger.info(
            "Outbox published event_id=%s event_type=%s",
            row.event_id,
            row.event_type,
        )
    return published


class OutboxPublisher:
    """Polls unpublished outbox rows and sends them to Kafka."""

    def __init__(
        self,
        session_factory: sessionmaker[Session] = SessionLocal,
        interval: float = POLL_INTERVAL_SECONDS,
    ) -> None:
        self._session_factory = session_factory
        self._interval = interval
        self._stop = Event()
        self._thread = Thread(target=self._run, name="order-outbox", daemon=True)

    @property
    def running(self) -> bool:
        return self._thread.is_alive()

    def start(self) -> None:
        self._thread.start()

    def stop(self, timeout: float = 15.0) -> None:
        self._stop.set()
        self._thread.join(timeout)

    def _run(self) -> None:
        publisher = get_publisher()
        while not self._stop.is_set():
            db = self._session_factory()
            try:
                publish_unpublished_events(db, publisher)
            except Exception:
                logger.exception("Outbox publisher failed a poll")
            finally:
                db.close()
            self._stop.wait(self._interval)
