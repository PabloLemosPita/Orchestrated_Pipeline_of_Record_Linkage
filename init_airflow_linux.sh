#!/bin/bash

set -e

echo -e "AIRFLOW_UID=$(id -u)" > .env

docker-compose up airflow-init

docker-compose up -d

sleep 15

xdg-open "http://localhost:8080"
