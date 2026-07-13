import json
import os
import random
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:29092")
USER_TOPIC = os.getenv("USER_EVENTS_TOPIC", "user-events")
CONTENT_TOPIC = os.getenv("CONTENT_METADATA_TOPIC", "content-metadata")
FEATURE_TOPIC = os.getenv("FEATURE_STORE_TOPIC", "feature-store")
HEALTH_PORT = int(os.getenv("PRODUCER_HEALTH_PORT", "8088"))
SIMULATION_STEP_SECONDS = int(os.getenv("SIMULATION_STEP_SECONDS", "30"))
REAL_SLEEP_SECONDS = float(os.getenv("REAL_SLEEP_SECONDS", "0.5"))
LATE_EVENT_RATE = float(os.getenv("LATE_EVENT_RATE", "0.08"))
RANDOM_SEED = int(os.getenv("RANDOM_SEED", "42"))

random.seed(RANDOM_SEED)


def to_iso(timestamp: datetime) -> str:
    return timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802
        if self.path == "/health":
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):  # noqa: A003
        return


def start_health_server() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


def ensure_topics() -> None:
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    topics = [
        NewTopic(USER_TOPIC, num_partitions=3, replication_factor=1),
        NewTopic(
            CONTENT_TOPIC,
            num_partitions=1,
            replication_factor=1,
            topic_configs={"cleanup.policy": "compact"},
        ),
        NewTopic(
            FEATURE_TOPIC,
            num_partitions=1,
            replication_factor=1,
            topic_configs={"cleanup.policy": "compact"},
        ),
    ]

    try:
        admin.create_topics(topics)
    except TopicAlreadyExistsError:
        pass


def build_content_catalog() -> list[dict[str, str]]:
    categories = ["movies", "sports", "music", "news", "gaming"]
    catalog = []
    now = datetime.now(timezone.utc)

    for index in range(60):
        content_id = f"content_{index}"
        catalog.append(
            {
                "content_id": content_id,
                "category": random.choice(categories),
                "creator_id": f"creator_{random.randint(1, 12)}",
                "publish_timestamp": to_iso(now - timedelta(minutes=index * 3)),
            }
        )

    return catalog


def publish_metadata_snapshot(producer: KafkaProducer, catalog: list[dict[str, str]]) -> None:
    for entry in catalog:
        producer.send(CONTENT_TOPIC, key=entry["content_id"], value=entry)
    producer.flush()


def update_metadata(producer: KafkaProducer, catalog: list[dict[str, str]]) -> None:
    entry = random.choice(catalog)
    entry["category"] = random.choice(["movies", "sports", "music", "news", "gaming"])
    entry["creator_id"] = f"creator_{random.randint(1, 12)}"
    entry["publish_timestamp"] = to_iso(datetime.now(timezone.utc))
    producer.send(CONTENT_TOPIC, key=entry["content_id"], value=entry)
    producer.flush()


def build_user_profile() -> dict[str, dict[str, object]]:
    return {
        "binge": {
            "users": [f"binge_{i}" for i in range(5)],
            "weights": [0.30, 0.35, 0.20, 0.15],
        },
        "news": {
            "users": [f"news_{i}" for i in range(5)],
            "weights": [0.60, 0.20, 0.12, 0.08],
        },
        "casual": {
            "users": [f"user_{i}" for i in range(10)],
            "weights": [0.50, 0.25, 0.15, 0.10],
        },
    }


def build_event(content_catalog: list[dict[str, str]], users: dict[str, dict[str, object]], simulation_clock: datetime) -> dict[str, object]:
    archetype = random.choice(list(users.values()))
    user = random.choice(archetype["users"])
    event_type = random.choices(["view", "click", "like", "share"], weights=archetype["weights"], k=1)[0]

    if random.random() < LATE_EVENT_RATE:
        event_time = simulation_clock - timedelta(seconds=random.randint(35, 90))
    else:
        event_time = simulation_clock

    content = random.choice(content_catalog)

    return {
        "user_id": user,
        "content_id": content["content_id"],
        "event_type": event_type,
        "dwell_time_ms": random.randint(200, 80000),
        "timestamp": to_iso(event_time),
    }


def main() -> None:
    start_health_server()
    ensure_topics()

    kafka_producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
        acks="all",
        linger_ms=10,
    )

    content_catalog = build_content_catalog()
    publish_metadata_snapshot(kafka_producer, content_catalog)

    users = build_user_profile()
    simulation_clock = datetime.now(timezone.utc)
    event_number = 0

    while True:
        simulation_clock += timedelta(seconds=SIMULATION_STEP_SECONDS)
        event = build_event(content_catalog, users, simulation_clock)
        kafka_producer.send(USER_TOPIC, value=event)
        kafka_producer.flush()

        event_number += 1
        if event_number % 30 == 0:
            update_metadata(kafka_producer, content_catalog)

        print(json.dumps(event), flush=True)
        time.sleep(REAL_SLEEP_SECONDS)


if __name__ == "__main__":
    main()