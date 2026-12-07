"""Settings and helpers shared by create_topic.py, produce.py and consume.py."""
import os
import sys
import time

from kafka import KafkaAdminClient
from kafka.errors import KafkaError

BOOTSTRAP_SERVERS = os.environ.get('BOOTSTRAP_SERVERS', '127.0.0.1:9092')
TOPIC = os.environ.get('DEMO_TOPIC', 'demo-topic')


def wait_for_broker(timeout_s=30):
    """Return an admin client once the broker answers, retrying for a while.

    A broker container that has just been (re)created can take a few seconds
    before it accepts Kafka connections.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
        # NoBrokersAvailable if nothing listens on the port. If Docker accepts
        # the connection but the broker is not up yet, kafka-python reports
        # UnrecognizedBrokerVersion instead. Both mean "not ready yet".
        except KafkaError:
            if time.monotonic() > deadline:
                print(f"No broker answered on {BOOTSTRAP_SERVERS} after {timeout_s}s",
                      file=sys.stderr)
                sys.exit(3)
            time.sleep(1)


def banner(text):
    print(f"\n=== {text} ===", flush=True)


def require_topic(admin, topic):
    """Stop with a clear message if the topic does not exist.

    Kafka clients auto-create a missing topic (with the broker's default of 1
    partition) when they ask for its metadata, which would quietly give the
    demo the wrong topic. list_topics() asks for all topics, so it never
    auto-creates one.
    """
    if topic not in admin.list_topics():
        print(f"Topic '{topic}' does not exist. Create it first: just create-topic",
              file=sys.stderr)
        sys.exit(4)
