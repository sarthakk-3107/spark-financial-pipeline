@echo off
REM ============================================================
REM  Run pytest unit tests inside the Spark container.
REM ============================================================

docker compose exec -T spark-master bash -c "cd /opt/spark-apps && python -m pytest tests/ -v"
