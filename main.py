"""
Raster Worker — Entry Point

Kafka consumer loop: minio-events topic-dən oxuyur,
hər eventi EventHandler-a ötürür.

KEDA ilə uyğun:
  - Graceful shutdown (SIGTERM handler)
  - Consumer group offset management
  - Clean exit — KEDA pod-u söndürəndə data itmir
"""
import numpy
import os
import sys
import signal
import logging
from confluent_kafka import Consumer, KafkaException, KafkaError

from config import Config
from event_handler import EventHandler

# ─── Logging Setup ────────────────────────────────────────

logging.basicConfig(
    level=getattr(logging, Config.LOG_LEVEL),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("raster-worker")

# ─── Temp Directory ──────────────────────────────────────

os.makedirs(Config.TEMP_DIR, exist_ok=True)

# ─── Graceful Shutdown ───────────────────────────────────

running = True


def shutdown_handler(signum, frame):
    """KEDA pod-u söndürəndə SIGTERM göndərir — təmiz çıxış."""
    global running
    logger.info(f"Signal alındı ({signum}), söndürülür...")
    running = False


signal.signal(signal.SIGTERM, shutdown_handler)
signal.signal(signal.SIGINT, shutdown_handler)

# ─── Kafka Consumer ──────────────────────────────────────


def create_consumer() -> Consumer:
    """Kafka consumer yarat."""
    conf = {
        "bootstrap.servers": Config.KAFKA_BOOTSTRAP_SERVERS,
        "group.id": Config.KAFKA_GROUP_ID,
        "auto.offset.reset": Config.KAFKA_AUTO_OFFSET_RESET,
        "enable.auto.commit": False,  # Manual commit — emal bitdikdən sonra
        "max.poll.interval.ms": 600000,  # 10 dəq — böyük fayllar üçün
        "session.timeout.ms": 30000,
    }
    return Consumer(conf)


def main():
    logger.info("═══════════════════════════════════════════")
    logger.info("   Raster Worker başladı")
    logger.info(f"   Kafka: {Config.KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"   Topic: {Config.KAFKA_TOPIC}")
    logger.info(f"   Group: {Config.KAFKA_GROUP_ID}")
    logger.info(f"   MinIO: {Config.MINIO_ENDPOINT}")
    logger.info("═══════════════════════════════════════════")

    consumer = create_consumer()
    consumer.subscribe([Config.KAFKA_TOPIC])

    handler = EventHandler()

    try:
        while running:
            # 1 saniyə gözlə — mesaj varsa götür
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Partition sonuna çatdı — normal
                    logger.debug(f"Partition sonu: {msg.topic()}[{msg.partition()}]")
                    continue
                else:
                    raise KafkaException(msg.error())

            # Mesajı emal et
            raw_value = msg.value().decode("utf-8")
            logger.info(
                f"Mesaj alındı: topic={msg.topic()} "
                f"partition={msg.partition()} offset={msg.offset()}"
            )

            should_commit = handler.handle(raw_value)

            if should_commit:
                consumer.commit(asynchronous=False)
                logger.debug("Offset commit edildi")

    except KeyboardInterrupt:
        logger.info("Keyboard interrupt — söndürülür...")

    except Exception as e:
        logger.error(f"Fatal xəta: {e}", exc_info=True)
        sys.exit(1)

    finally:
        handler.shutdown()
        consumer.close()
        logger.info("Raster Worker söndürüldü.")


if __name__ == "__main__":
    main()
