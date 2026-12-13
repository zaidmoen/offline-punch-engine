#!/usr/bin/env bash
# Walks the read and write path with curl: enroll -> offline batch -> lost-response retry -> pull -> PowerSync.
set -euo pipefail
API="http://127.0.0.1:${API_HOST_PORT:-18080}"; PS="http://127.0.0.1:${POWERSYNC_HOST_PORT:-18090}"
ADMIN="X-Admin-Key: local-admin-key-not-a-secret"
uuid() { python -c 'import uuid;print(uuid.uuid4())'; }
now() { python -c 'import datetime;print(datetime.datetime.now(datetime.timezone.utc).isoformat())'; }
json() { python -c "import json,sys;print(json.load(sys.stdin)$1)"; }

echo "1. admin issues single-use enrollment code (stands in for the existing IdP)"
CODE=$(curl -fsS -X POST "$API/v1/admin/enrollment-codes" -H "$ADMIN" -H 'content-type: application/json' \
  -d '{"tenant_id":"tenant-a","location_id":"loc-a1"}' | json "['enrollment_code']")
echo "2. device enrolls -> access JWT (10 min) + rotating refresh token"
TOK=$(curl -fsS -X POST "$API/v1/auth/enroll" -H 'content-type: application/json' \
  -d "{\"enrollment_code\":\"$CODE\",\"device_label\":\"demo\"}")
AT=$(echo "$TOK" | json "['access_token']")
OP1=$(uuid); OP2=$(uuid)
BODY="{\"ops\":[{\"op_id\":\"$OP1\",\"seq\":1,\"type\":\"PUNCH\",\"payload\":{\"punch_id\":\"$(uuid)\",\"employee_id\":\"e100\",\"punch_type\":\"CLOCK_IN\",\"device_time\":\"$(now)\"}},{\"op_id\":\"$OP2\",\"seq\":2,\"type\":\"PUNCH\",\"payload\":{\"punch_id\":\"$(uuid)\",\"employee_id\":\"e200\",\"punch_type\":\"CLOCK_IN\",\"device_time\":\"$(now)\"}}]}"
echo "3. upload two queued offline punches (second is another tenant's employee -> rejected)"
curl -fsS -X POST "$API/v1/sync/push" -H "Authorization: Bearer $AT" -H 'content-type: application/json' -d "$BODY"; echo
echo "4. response lost -> client resends identical batch -> DUPLICATE, same rev, no second effect"
curl -fsS -X POST "$API/v1/sync/push" -H "Authorization: Bearer $AT" -H 'content-type: application/json' -d "$BODY"; echo
echo "5. pull authoritative changes from DynamoDB (Option C read path)"
curl -fsS "$API/v1/sync/pull?cursor=0" -H "Authorization: Bearer $AT"; echo
if curl -fsS -o /dev/null "$PS/probes/liveness" 2>/dev/null; then
  echo "6. same token on PowerSync (Option B read path, after CDC projection)"
  sleep 2
  curl -sS -N --max-time 3 -X POST "$PS/sync/stream" -H "Authorization: Token $AT" -H 'content-type: application/json' \
    -d '{"buckets":[],"raw_data":true}' | head -c 1200 || true; echo
fi
