"""End-to-end load-test / benchmark harness for StreamScope.

Measures the pipeline's real numbers rather than guessing them:

  * PRODUCE throughput  - how fast we can push events into Kafka;
  * END-TO-END latency  - per-message produce->consume delay, under load,
    reported as p50 / p95 / p99 / max;
  * CONSUME throughput  - how fast a consumer drains them back.

A dedicated consumer thread (its own group, reading only new records) times
each message as it arrives, while the main thread produces at a target rate.
It runs against its own topic so it never disturbs the live pipeline.

Usage (from the host, after `docker compose up`):

    pip install kafka-python
    python scripts/benchmark.py --events 20000 --rate 0

    --events N   number of events to push (default 20000)
    --rate R     target events/sec, or 0 for unthrottled max (default 0)
    --bootstrap  Kafka bootstrap (default localhost:29092, the host listener)
"""
import argparse
import json
import threading
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def consume_loop(bootstrap, topic, group, target, latencies, done):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group,
        auto_offset_reset="latest",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=15000,
    )
    # force partition assignment before the producer starts
    consumer.poll(timeout_ms=1000)
    consumer.seek_to_end()
    done["ready"] = True

    seen = 0
    for message in consumer:
        now = time.time()
        latencies.append((now - message.value["produced_at"]) * 1000.0)
        seen += 1
        if seen >= target:
            break
    done["consumed"] = seen
    consumer.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=20000)
    ap.add_argument("--rate", type=float, default=0)
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--topic", default="benchmark-events")
    args = ap.parse_args()

    latencies = []
    done = {"ready": False, "consumed": 0}
    group = f"bench-{uuid.uuid4().hex[:8]}"

    consumer_thread = threading.Thread(
        target=consume_loop,
        args=(args.bootstrap, args.topic, group, args.events, latencies, done),
        daemon=True,
    )
    consumer_thread.start()

    print(f"benchmark: warming up consumer (group {group})...")
    for _ in range(100):
        if done["ready"]:
            break
        time.sleep(0.1)
    time.sleep(1.0)  # let the assignment settle

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        linger_ms=10,
        batch_size=64 * 1024,
        compression_type="gzip",
    )

    print(f"benchmark: producing {args.events} events "
          f"({'max rate' if args.rate == 0 else str(args.rate) + ' evt/s'})...")

    interval = 1.0 / args.rate if args.rate > 0 else 0
    t0 = time.time()
    for i in range(args.events):
        producer.send(args.topic, {"seq": i, "produced_at": time.time(),
                                   "payload": "x" * 128})
        if interval:
            time.sleep(interval)
    producer.flush()
    produce_secs = time.time() - t0
    print(f"benchmark: produced in {produce_secs:.2f}s "
          f"({args.events / produce_secs:,.0f} evt/s). draining...")

    consumer_thread.join(timeout=30)
    end = time.time()

    ordered = sorted(latencies)
    consume_secs = max(end - t0, 1e-6)
    print("\n" + "=" * 52)
    print(" StreamScope benchmark results")
    print("=" * 52)
    print(f" events produced      : {args.events:,}")
    print(f" events consumed      : {done['consumed']:,}")
    print(f" produce throughput   : {args.events / produce_secs:,.0f} evt/s")
    print(f" consume throughput   : {done['consumed'] / consume_secs:,.0f} evt/s")
    print(" end-to-end latency (ms):")
    print(f"   p50 : {percentile(ordered, 50):8.1f}")
    print(f"   p95 : {percentile(ordered, 95):8.1f}")
    print(f"   p99 : {percentile(ordered, 99):8.1f}")
    print(f"   max : {(max(ordered) if ordered else 0):8.1f}")
    print("=" * 52)
    producer.close()


if __name__ == "__main__":
    main()
