-- Show what Nisshi stored in PostgreSQL for one topic.
-- Usage: psql -v topic=demo-topic < inspect.sql

\echo '\n=== topic and partitions ==='
SELECT t.name AS topic, t.partitions, t.replication_factor, t.created_at
FROM topic t
WHERE t.name = :'topic';

\echo '\n=== records, one row per Kafka message ==='
SELECT tp.partition,
       r.offset_id AS "offset",
       convert_from(r.k, 'UTF8') AS key,
       convert_from(r.v, 'UTF8') AS value,
       r.timestamp
FROM record r
JOIN topition tp ON tp.id = r.topition
JOIN topic t ON t.id = tp.topic
WHERE t.name = :'topic'
ORDER BY tp.partition, r.offset_id;

\echo '\n=== committed consumer group offsets ==='
SELECT g.name AS consumer_group, tp.partition, o.committed_offset
FROM consumer_offset o
JOIN consumer_group g ON g.id = o.consumer_group
JOIN topition tp ON tp.id = o.topition
JOIN topic t ON t.id = tp.topic
WHERE t.name = :'topic'
ORDER BY g.name, tp.partition;
