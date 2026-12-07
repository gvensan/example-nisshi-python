#!/usr/bin/env python
"""Step 1: create the demo topic with the Kafka admin API, then exit."""
import argparse
import sys

from kafka import KafkaConsumer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from demo_common import BOOTSTRAP_SERVERS, TOPIC, banner, wait_for_broker


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--topic', default=TOPIC)
    parser.add_argument('--partitions', type=int, default=3)
    args = parser.parse_args()

    banner(f"create topic '{args.topic}' on {BOOTSTRAP_SERVERS}")
    admin = wait_for_broker()
    try:
        admin.create_topics([NewTopic(name=args.topic,
                                      num_partitions=args.partitions,
                                      replication_factor=1)])
        print(f"created '{args.topic}' with {args.partitions} partitions")
    except TopicAlreadyExistsError:
        print(f"'{args.topic}' already exists, leaving it as is")
    finally:
        admin.close()

    # Read the topic back from the broker's metadata, as any client would.
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS)
    partitions = sorted(consumer.partitions_for_topic(args.topic) or [])
    consumer.close()
    print(f"broker reports partitions: {partitions}")
    if len(partitions) != args.partitions:
        print(f"'{args.topic}' has {len(partitions)} partition(s), expected {args.partitions}. "
              f"Reset it with: just reset-demo", file=sys.stderr)
        sys.exit(5)


if __name__ == '__main__':
    main()
