#!/usr/bin/env python
"""Step 3: join a consumer group, read every message the group has not seen
yet, commit the group's offsets, then exit.

Run it again with the same --group and it reads only messages produced since
the last run. Use a new --group to replay the topic from offset 0."""
import argparse
import sys
import time

from kafka import KafkaConsumer, TopicPartition

from demo_common import BOOTSTRAP_SERVERS, TOPIC, banner, require_topic, wait_for_broker


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--topic', default=TOPIC)
    parser.add_argument('--group', default='demo')
    parser.add_argument('--idle-seconds', type=float, default=3,
                        help="stop after this long with no new messages")
    args = parser.parse_args()

    banner(f"consume '{args.topic}' as group '{args.group}' on {BOOTSTRAP_SERVERS}")
    admin = wait_for_broker()
    require_topic(admin, args.topic)
    admin.close()

    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS,
                             group_id=args.group,
                             # A group with no committed offsets starts at the
                             # beginning of the log.
                             auto_offset_reset='earliest',
                             # Commit explicitly at the end, so the demo shows
                             # exactly what the group has consumed.
                             enable_auto_commit=False)
    consumer.subscribe([args.topic])

    received = 0
    started = time.monotonic()
    # Joining a group can take a few seconds, so the idle clock only starts
    # once the group has assigned us partitions.
    last_activity = None
    while True:
        batches = consumer.poll(timeout_ms=500)
        now = time.monotonic()
        if batches:
            last_activity = now
        for records in batches.values():
            for r in records:
                received += 1
                print(f"read   partition={r.partition} offset={r.offset:<3} "
                      f"key={r.key.decode() if r.key else None} "
                      f"value={r.value.decode(errors='replace')}")

        if last_activity is None and consumer.assignment():
            last_activity = now
        if last_activity is not None and now - last_activity > args.idle_seconds:
            break
        if last_activity is None and now - started > 30:
            print("gave up waiting for a partition assignment after 30s", file=sys.stderr)
            break

    if received:
        consumer.commit()

    print(f"read {received} message(s)")
    for tp in sorted(consumer.assignment(), key=lambda tp: tp.partition):
        committed = consumer.committed(TopicPartition(tp.topic, tp.partition))
        print(f"group '{args.group}' committed offset on partition {tp.partition}: {committed}")

    consumer.close()


if __name__ == '__main__':
    main()
