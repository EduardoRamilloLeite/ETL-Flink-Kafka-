from __future__ import annotations

import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer
from faker import Faker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("producer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "sales-transactions")
PRODUCE_INTERVAL_SECONDS = float(os.environ.get("PRODUCE_INTERVAL_SECONDS", "1.0"))

CATEGORIES = {
    "Electronics": ["Wireless Headphones", "Smartphone", "Laptop", "Smartwatch", "Bluetooth Speaker"],
    "Clothing": ["T-Shirt", "Jeans", "Jacket", "Sneakers", "Hoodie"],
    "Home & Kitchen": ["Blender", "Air Fryer", "Coffee Maker", "Cookware Set", "Vacuum Cleaner"],
    "Sports": ["Yoga Mat", "Dumbbell Set", "Running Shoes", "Bicycle", "Tennis Racket"],
    "Toys": ["Building Blocks", "Puzzle", "Remote Control Car", "Board Game", "Action Figure"],
    "Books": ["Novel", "Cookbook", "Biography", "Comic Book", "Textbook"],
    "Beauty": ["Face Cream", "Shampoo", "Perfume", "Lipstick", "Sunscreen"],
    "Groceries": ["Olive Oil", "Coffee Beans", "Pasta", "Cereal", "Honey"],
}
BRANDS = ["Nova", "Zenith", "Orbit", "Lumen", "Vertex", "Crestline", "Northwind", "Pioneer"]
CURRENCIES = ["USD", "EUR", "BRL", "GBP"]
PAYMENT_METHODS = ["credit_card", "debit_card", "pix", "boleto", "paypal", "cash"]

fake = Faker()


def build_transaction() -> dict:
    category = random.choice(list(CATEGORIES.keys()))
    product = random.choice(CATEGORIES[category])
    quantity = random.randint(1, 10)
    unit_price = round(random.uniform(5.0, 800.0), 2)

    return {
        "id": str(uuid.uuid4()),
        "product": product,
        "category": category,
        "price": unit_price,
        "quantity": quantity,
        "brand": random.choice(BRANDS),
        "currency": random.choice(CURRENCIES),
        "customer": fake.name(),
        "transaction_date": datetime.now(timezone.utc).isoformat(),
        "payment_method": random.choice(PAYMENT_METHODS),
    }


def delivery_report(err, msg) -> None:
    if err is not None:
        log.error("Message delivery failed: %s", err)


def _raise_keyboard_interrupt(signum, frame) -> None:
    raise KeyboardInterrupt()


def main() -> int:
    signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)

    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "sales-transaction-producer",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 50,
        }
    )

    log.info("Connecting to %s, publishing to topic '%s'.", KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC)
    log.info("Press Ctrl+C to stop.")

    sent = 0
    try:
        while True:
            transaction = build_transaction()
            payload = json.dumps(transaction).encode("utf-8")

            producer.produce(
                topic=KAFKA_TOPIC,
                key=transaction["id"].encode("utf-8"),
                value=payload,
                callback=delivery_report,
            )
            producer.poll(0)

            sent += 1
            log.info(
                "[%d] %s | %s (%s) x%d @ %.2f %s",
                sent,
                transaction["id"][:8],
                transaction["product"],
                transaction["category"],
                transaction["quantity"],
                transaction["price"],
                transaction["currency"],
            )

            time.sleep(PRODUCE_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        log.info("Shutting down producer (%d messages sent this session)...", sent)
        return 0
    except KafkaException:
        log.exception("Kafka error while producing.")
        return 1
    except Exception:
        log.exception("Unexpected producer error.")
        return 1
    finally:
        pending = producer.flush(timeout=10)
        if pending > 0:
            log.warning("%d messages were not acknowledged before the flush timeout.", pending)
        else:
            log.info("All pending messages were delivered.")


if __name__ == "__main__":
    sys.exit(main())
