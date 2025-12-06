#!/bin/bash

set -e

echo -e "AIRFLOW_UID=$(id -u)" > .env

docker-compose up airflow-init

docker-compose up -d

sleep 60

xdg-open "http://localhost:8080"
