#!/usr/bin/env python
"""Reset between rehearsals: delete the demo topic (its messages and committed
offsets go with it) and the 'demo' and 'replay-*' consumer groups."""
import argparse

from demo_common import TOPIC, banner, wait_for_broker


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--topic', default=TOPIC)
    args = parser.parse_args()

    banner(f"reset '{args.topic}'")
    admin = wait_for_broker()

    if args.topic in admin.list_topics():
        admin.delete_topics([args.topic])
        print(f"deleted topic '{args.topic}'")
    else:
        print(f"topic '{args.topic}' not found, nothing to delete")

    groups = [g for g, _ in admin.list_consumer_groups()
              if g == 'demo' or g.startswith('replay-')]
    if groups:
        admin.delete_consumer_groups(groups)
        print(f"deleted consumer groups: {', '.join(sorted(groups))}")

    admin.close()


if __name__ == '__main__':
    main()
