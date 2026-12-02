#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
mkdir -p .data

TEMPORAL_LOG=.data/temporal.log
WORKER_LOG=.data/worker.log
SERVER_LOG=.data/server.log

rm -f "$ROOT/.data/e2e.db"
temporal server start-dev --namespace default --db-filename "$ROOT/.data/e2e.db" >"$TEMPORAL_LOG" 2>&1 &
TEMPORAL_PID=$!
trap 'kill ${TEMPORAL_PID:-} ${WORKER_PID:-} ${SERVER_PID:-} 2>/dev/null || true' EXIT

for _ in $(seq 1 60); do
  temporal operator namespace describe default >/dev/null 2>&1 && break
  sleep 0.25
done

TEMPORAL_ADDRESS=127.0.0.1:7233 go run ./cmd/worker >"$WORKER_LOG" 2>&1 &
WORKER_PID=$!
TEMPORAL_ADDRESS=127.0.0.1:7233 WORKSHOP_HTTP_ADDR=127.0.0.1:8080 go run ./cmd/server >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 40); do
  curl --fail --silent http://127.0.0.1:8080/health >/dev/null 2>&1 && break
  sleep 0.25
done

curl --fail --silent -X POST http://127.0.0.1:8080/api/update
curl --fail --silent http://127.0.0.1:8080/api/snapshot

# 1. Schedules: create, pause, unpause, trigger, backfill, verify status, delete
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"scheduleId":"e2e-schedule","label":"e2e-report","interval":"1m"}' \
  http://127.0.0.1:8080/api/schedules/create | jq -e '.exists == true and .state == "ACTIVE"' >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"scheduleId":"e2e-schedule"}' \
  http://127.0.0.1:8080/api/schedules/pause | jq -e '.paused == true and .state == "PAUSED"' >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"scheduleId":"e2e-schedule"}' \
  http://127.0.0.1:8080/api/schedules/unpause | jq -e '.paused == false and .state == "ACTIVE"' >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"scheduleId":"e2e-schedule"}' \
  http://127.0.0.1:8080/api/schedules/trigger >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"scheduleId":"e2e-schedule"}' \
  http://127.0.0.1:8080/api/schedules/backfill >/dev/null
sleep 1
curl --fail --silent "http://127.0.0.1:8080/api/schedules/status?scheduleId=e2e-schedule" | jq -e '.actionCount >= 1' >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"scheduleId":"e2e-schedule"}' \
  http://127.0.0.1:8080/api/schedules/delete | jq -e '.exists == false' >/dev/null

# 2. Start Delay: schedule +30s, verify WAITING_IN_START_DELAY, plain signal stays waiting, Signal-With-Start bypasses delay
DELAY_WF=$(curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"reportName":"e2e-delay","delaySeconds":30}' \
  http://127.0.0.1:8080/api/start-delay/schedule | jq -r '.workflowId')
curl --fail --silent "http://127.0.0.1:8080/api/start-delay/status?workflowId=${DELAY_WF}" | jq -e '.status == "WAITING_IN_START_DELAY"' >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d "{\"workflowId\":\"${DELAY_WF}\",\"reason\":\"e2e-plain\"}" \
  http://127.0.0.1:8080/api/start-delay/signal >/dev/null
sleep 1
curl --fail --silent "http://127.0.0.1:8080/api/start-delay/status?workflowId=${DELAY_WF}" | jq -e '.status == "WAITING_IN_START_DELAY" and .hasSignaled == true' >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d "{\"workflowId\":\"${DELAY_WF}\",\"reportName\":\"e2e-delay\",\"delaySeconds\":30}" \
  http://127.0.0.1:8080/api/start-delay/signal-with-start >/dev/null
for _ in $(seq 1 20); do
  if curl --fail --silent "http://127.0.0.1:8080/api/start-delay/status?workflowId=${DELAY_WF}" | jq -e '.status == "COMPLETED" and .result.expedited == true' >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
done
curl --fail --silent "http://127.0.0.1:8080/api/start-delay/status?workflowId=${DELAY_WF}" | jq -e '.status == "COMPLETED" and .result.expedited == true' >/dev/null

# 3. Typed Search Attributes: create, escalate live, filter query, finish
SA_WF=$(curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d '{"title":"e2e-ledger","team":"payments","env":"staging","priority":20}' \
  http://127.0.0.1:8080/api/search-attributes/create | jq -r '.workflowId')
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d "{\"workflowId\":\"${SA_WF}\",\"priority\":90}" \
  http://127.0.0.1:8080/api/search-attributes/escalate | jq -e '.state.priority == 90 and .state.env == "staging"' >/dev/null
for _ in $(seq 1 20); do
  if curl --fail --silent "http://127.0.0.1:8080/api/search-attributes/list?filterTeam=payments&filterEnv=staging&filterMinPriority=80" | jq -e --arg id "$SA_WF" 'any(.executions[]; .workflowId == $id and .priority == 90 and .env == "staging")' >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
done
curl --fail --silent "http://127.0.0.1:8080/api/search-attributes/list?filterTeam=payments&filterEnv=staging&filterMinPriority=80" | jq -e --arg id "$SA_WF" 'any(.executions[]; .workflowId == $id and .priority == 90 and .env == "staging")' >/dev/null
curl --fail --silent -X POST -H 'Content-Type: application/json' \
  -d "{\"workflowId\":\"${SA_WF}\"}" \
  http://127.0.0.1:8080/api/search-attributes/finish >/dev/null
echo "e2e ok"
