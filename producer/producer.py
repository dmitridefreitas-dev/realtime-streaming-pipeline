"""Synthetic playback-event producer.

Emits a continuous stream of media playback events (play, pause, buffer,
complete, error, ...) to a Kafka topic, mimicking the telemetry a video
streaming platform collects from client devices. Events are keyed by
content_id so all events for a title land on the same partition.
"""
import json
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from prometheus_client import Counter, start_http_server

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "playback-events")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "20"))
PROM_PORT = int(os.getenv("PROM_PORT", "9101"))

M_PRODUCED = Counter("rsp_events_produced_total", "Events produced to Kafka")

# A small catalog of fictional titles so the aggregates read like a real service.
CATALOG = [
    ("TT-1001", "Skyline Runners"),
    ("TT-1002", "The Quiet Harbor"),
    ("TT-1003", "Nightshift Detectives"),
    ("TT-1004", "Orbital"),
    ("TT-1005", "Chef's Table Live"),
    ("TT-1006", "Deep Blue Frontier"),
    ("TT-1007", "The Grand Tourney"),
    ("TT-1008", "Paper Kingdoms"),
    ("TT-1009", "Midnight Diner Sessions"),
    ("TT-1010", "Signal Lost"),
    ("TT-1011", "Continental Drift"),
    ("TT-1012", "The Last Broadcast"),
]

DEVICES = ["ios", "android", "tvos", "web", "roku", "firetv"]
REGIONS = ["us-east", "us-west", "eu-west", "eu-central", "ap-south", "sa-east"]
EVENT_TYPES = ["play", "pause", "resume", "seek", "buffer", "complete", "error"]
EVENT_WEIGHTS = [0.34, 0.14, 0.12, 0.10, 0.14, 0.10, 0.06]
BITRATE_LADDER = [480, 720, 1080, 1440, 2160]

_running = True


def _stop(signum, frame):
    global _running
    _running = False


def connect_producer():
    """Connect to Kafka, retrying until the broker is reachable."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                linger_ms=50,          # batch window: trade a little latency for throughput
                batch_size=32 * 1024,  # up to 32 KB per partition batch
                compression_type="gzip",
                retries=5,
            )
            print(f"[producer] connected to {BOOTSTRAP}", flush=True)
            return producer
        except NoBrokersAvailable:
            print("[producer] Kafka not ready, retrying in 3s...", flush=True)
            time.sleep(3)


def make_event():
    content_id, title = random.choice(CATALOG)
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"u{random.randint(1, 5000):05d}",
        "session_id": f"s{random.randint(1, 20000):05d}",
        "content_id": content_id,
        "content_title": title,
        "event_type": event_type,
        "device": random.choice(DEVICES),
        "region": random.choice(REGIONS),
        "bitrate_kbps": random.choice(BITRATE_LADDER),
        "buffer_ms": random.randint(150, 4000) if event_type == "buffer" else 0,
        "position_s": round(random.uniform(0, 5400), 1),
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


def main():
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    start_http_server(PROM_PORT)
    print(f"[producer] Prometheus metrics on :{PROM_PORT}", flush=True)

    producer = connect_producer()
    interval = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 0.05
    print(
        f"[producer] streaming to topic '{TOPIC}' at ~{EVENTS_PER_SECOND} events/s",
        flush=True,
    )

    sent = 0
    while _running:
        event = make_event()
        producer.send(TOPIC, key=event["content_id"], value=event)
        M_PRODUCED.inc()
        sent += 1
        if sent % 100 == 0:
            producer.flush()
            print(f"[producer] sent {sent} events", flush=True)
        time.sleep(interval)

    print(f"[producer] shutting down after {sent} events", flush=True)
    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()
