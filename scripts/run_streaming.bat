@echo off
REM ============================================================
REM  Run the Spark Structured Streaming job (Kafka -> alerts)
REM  Run in one terminal; run scripts\run_producer.bat in another.
REM ============================================================

echo Starting Spark Structured Streaming job ...
docker compose exec spark-master spark-submit ^
    --master spark://spark-master:7077 ^
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 ^
    /opt/spark-apps/src/streaming/streaming_processor.py
