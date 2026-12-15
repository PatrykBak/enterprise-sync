#!/bin/bash
set -e

echo "Starting Docker infrastructure..."

if [ ! -f .env ]; then
  echo ".env file not found. Copying from .env.example..."
  cp .env.example .env
fi

docker compose up -d

wait_for_healthy_service() {
  local service_name=$1
  echo -n "Waiting for $service_name to be healthy"
  
  local max_retries=60
  local retries=0
  local status=""

  while [ "$status" != "healthy" ]; do
    sleep 2
    echo -n "."
    
    local container_id
    container_id=$(docker compose ps -q "$service_name")
    if [ -n "$container_id" ]; then
      status=$(docker inspect -f '{{.State.Health.Status}}' "$container_id" 2>/dev/null || echo "starting")
    fi

    retries=$((retries + 1))
    if [ "$retries" -ge "$max_retries" ]; then
      echo ""
      echo "Error: $service_name failed to become healthy in time."
      exit 1
    fi
  done
  
  echo ""
  echo "$service_name is ready!"
}

wait_for_healthy_service "postgres"
wait_for_healthy_service "redis"
wait_for_healthy_service "rabbitmq"
wait_for_healthy_service "minio"

echo "Infrastructure is up and running."

echo "Applying Prisma schema..."
pnpm --filter "integration-worker" prisma:generate
pnpm --filter "integration-worker" prisma:migrate

echo "Building shared library..."
pnpm --filter "@enterprise-sync/shared" build

echo "Starting shared watcher, api-gateway and integration-worker in parallel..."
pnpm --parallel --filter "@enterprise-sync/shared" --filter "api-gateway" --filter "integration-worker" start:dev