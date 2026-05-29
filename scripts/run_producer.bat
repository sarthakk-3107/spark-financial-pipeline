@echo off
REM ============================================================
REM  Publish synthetic events to Kafka for the streaming consumer.
REM ============================================================

echo Starting Kafka producer (transactions-raw @ 5 evt/sec) ...
docker compose exec spark-master python ^
    /opt/spark-apps/src/streaming/kafka_producer.py ^
    --bootstrap kafka:9092 ^
    --topic transactions-raw ^
    --rate 5
