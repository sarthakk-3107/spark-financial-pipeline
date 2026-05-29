@echo off
REM ============================================================
REM  Build and start the full stack (Spark + Kafka + Airflow).
REM  First run takes ~5 minutes (downloads images + builds).
REM ============================================================

echo Building and starting containers ...
docker compose up -d --build
if errorlevel 1 goto :fail

echo.
echo Waiting 60 seconds for services to be ready ...
timeout /t 60 /nobreak >nul

echo.
echo Container status:
docker compose ps

echo.
echo Stack is up. Web UIs:
echo   Spark Master:   http://localhost:8080
echo   Spark Worker:   http://localhost:8081
echo   Airflow:        http://localhost:8088  (admin / admin)
exit /b 0

:fail
echo Stack failed to start. Run "docker compose logs" to investigate.
exit /b 1
