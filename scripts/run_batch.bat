@echo off
REM ============================================================
REM  Run full batch pipeline: data gen -> ETL -> analytics
REM  Usage:  scripts\run_batch.bat
REM ============================================================
setlocal

echo === 1/3  Generating synthetic data ===
docker compose exec -T spark-master python /opt/spark-apps/src/etl/data_generator.py --rows 100000
if errorlevel 1 goto :fail

echo.
echo === 2/3  Running batch ETL ===
docker compose exec -T spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/etl/batch_etl.py
if errorlevel 1 goto :fail

echo.
echo === 3/3  Running Spark SQL analytics ===
docker compose exec -T spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/analytics/spark_sql_analytics.py
if errorlevel 1 goto :fail

echo.
echo Done. Output is in .\data\processed\
exit /b 0

:fail
echo.
echo Pipeline failed. See logs above.
exit /b 1
