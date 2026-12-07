set dotenv-load

docker-compose-up:
    docker compose up --detach

docker-compose-down:
    docker compose down --volumes

docker-compose-ps:
    docker compose ps

docker-compose-logs:
    docker compose logs

codespace-create:
    gh codespace create \
        --repo $(gh repo view --json nameWithOwner --jq .nameWithOwner) \
        --branch $(git branch --show-current) \
        --machine basicLinux32gb

codespace-delete:
    gh codespace ls \
        --repo $(gh repo view \
            --json nameWithOwner \
            --jq .nameWithOwner) \
        --json name \
        --jq '.[].name' | xargs --no-run-if-empty -n1 gh codespace delete --codespace

codespace-logs:
    gh codespace logs \
        --codespace $(gh codespace ls \
            --repo $(gh repo view \
                --json nameWithOwner \
                --jq .nameWithOwner) \
            --json name \
            --jq '.[].name')

codespace-ls:
    gh codespace list \
        --repo $(gh repo view \
            --json nameWithOwner \
            --jq .nameWithOwner)

codespace-ssh:
    gh codespace ssh \
        --codespace $(gh codespace ls \
            --repo $(gh repo view \
                --json nameWithOwner \
                --jq .nameWithOwner) \
            --json name \
            --jq '.[].name')

# --- Meetup demo: create, produce and consume as separate programs ---------

# step 1: create the demo topic (3 partitions)
create-topic partitions="3":
    uv run create_topic.py --partitions {{partitions}}

# step 2: send N keyed messages, then exit
produce count="6":
    uv run produce.py --count {{count}}

# step 3: read what the group has not seen yet, commit, then exit
consume group="demo":
    uv run consume.py --group {{group}}

# replace the broker with a brand new container (its data stays in PostgreSQL)
recreate-broker:
    @echo "\n=== replace the Nisshi broker container ==="
    docker compose up --detach --force-recreate --wait nisshi
    docker compose ps nisshi

# show the demo topic, its records and the committed offsets in PostgreSQL
inspect-db topic="demo-topic":
    docker compose exec -T db psql --quiet -U postgres -v topic={{topic}} < inspect.sql

# delete the demo topic and its consumer groups, to rehearse from scratch
reset-demo:
    uv run reset_demo.py

# the whole story, step by step, pausing between steps
demo:
    just reset-demo
    @read -p "press enter to create the topic..." _
    just create-topic
    @read -p "press enter to produce 6 messages..." _
    just produce 6
    @read -p "press enter to replace the broker container..." _
    just recreate-broker
    @read -p "press enter to consume as group 'demo' (expect the 6 messages)..." _
    just consume demo
    @read -p "press enter to consume as 'demo' again (expect nothing new)..." _
    just consume demo
    @read -p "press enter to produce 3 more and consume as 'demo' (expect only the 3)..." _
    just produce 3
    just consume demo
    @read -p "press enter to replay everything with a brand new group..." _
    just consume replay-$(date +%s)
    @read -p "press enter to look inside PostgreSQL..." _
    just inspect-db
