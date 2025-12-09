@echo off

echo AIRFLOW_UID=50000 > .env

docker-compose up airflow-init

docker-compose up -d

timeout /t 60

start "" "http://localhost:8080"

exit
