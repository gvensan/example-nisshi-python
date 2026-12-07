#!/usr/bin/env python
"""Step 2: send a batch of keyed messages, wait for the broker to acknowledge
each one, then exit. Nothing is left running that could hand the messages to a
consumer later, so a consumer can only get them from the broker's storage."""
import argparse
import json
import time

from kafka import KafkaProducer

from demo_common import BOOTSTRAP_SERVERS, TOPIC, banner, require_topic, wait_for_broker

CITIES = ['bengaluru', 'mumbai', 'hyderabad']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--topic', default=TOPIC)
    parser.add_argument('--count', type=int, default=6)
    args = parser.parse_args()

    banner(f"produce {args.count} messages to '{args.topic}' on {BOOTSTRAP_SERVERS}")
    admin = wait_for_broker()
    require_topic(admin, args.topic)
    admin.close()

    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS,
                             acks='all',
                             key_serializer=str.encode,
                             value_serializer=lambda v: json.dumps(v).encode())

    batch = time.strftime('%H:%M:%S')
    for seq in range(args.count):
        # The same key always lands on the same partition, so messages for one
        # city stay in order. With 3 partitions these keys land on one each.
        key = CITIES[seq % len(CITIES)]
        value = {'batch': batch, 'seq': seq}
        meta = producer.send(args.topic, key=key, value=value).get(timeout=10)
        print(f"acked  partition={meta.partition} offset={meta.offset:<3} "
              f"key={key} value={json.dumps(value)}")

    producer.flush()
    producer.close()
    print("producer closed and exited")


if __name__ == '__main__':
    main()
