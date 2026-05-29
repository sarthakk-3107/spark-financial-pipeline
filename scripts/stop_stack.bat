@echo off
REM ============================================================
REM  Stop the full stack and remove containers.
REM  Volumes/data are preserved.
REM ============================================================

echo Stopping all containers ...
docker compose down

echo Done.
