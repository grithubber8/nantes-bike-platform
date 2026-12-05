"""Stage 1A: prove that Python can talk to the broker.

Sends three small events to a topic, then reads them back and prints where each one landed.
Run it with the broker up:  docker compose up -d
"""
import json
import sys
import time
import uuid

from confluent_kafka import Consumer, Producer

BOOTSTRAP_SERVERS = "localhost:19092"   # the "external" door from docker-compose.yml
TOPIC = "bike.station_status.raw"


def report_delivery(error, message):
    """Called by the producer once the broker has confirmed (or refused) a message."""
    if error is not None:
        print(f"  delivery FAILED: {error}")
    else:
        print(f"  delivered: key={message.key().decode()} partition={message.partition()} offset={message.offset()}")


def send_events(run_id):
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    print("Producing 3 events (keys 1, 2, 1):")
    for station_id in ("1", "2", "1"):
        event = {"run_id": run_id, "station_id": station_id}
        producer.produce(
            TOPIC,
            key=station_id,                          # same key -> same partition -> order kept
            value=json.dumps(event).encode("utf-8"),
            on_delivery=report_delivery,
        )
    still_waiting = producer.flush(10)               # wait up to 10 s for the broker's confirmations
    if still_waiting:
        sys.exit(f"\nCould not reach the broker at {BOOTSTRAP_SERVERS}. "
                 "Is it running? Try: docker compose ps")


def read_events(run_id, wanted=3, timeout_seconds=20):
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": f"hello-{run_id}",               # a new group, so we read from the start
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    print("\nReading them back:")
    found = 0
    deadline = time.monotonic() + timeout_seconds
    try:
        while found < wanted and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                print(f"  consumer error: {message.error()}")
                continue
            try:
                event = json.loads(message.value())
            except ValueError:
                continue                              # skip messages that are not our JSON events
            if event.get("run_id") != run_id:
                continue                              # skip events from earlier experiments
            found += 1
            print(f"  read: key={message.key().decode()} partition={message.partition()} "
                  f"offset={message.offset()} value={event}")
    finally:
        consumer.close()
    if found < wanted:
        sys.exit(f"\nOnly read {found} of {wanted} events. Does the topic exist? "
                 f"Try: docker compose exec redpanda-0 rpk topic list")
    print("\nOK: the round trip works.")


if __name__ == "__main__":
    run = uuid.uuid4().hex[:8]
    send_events(run)
    read_events(run)
