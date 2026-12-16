#!/usr/bin/env sh
# jobgate's client in the realm freva, for `just dev`: confidential, with
# standard token exchange, and an audience mapper on freva's client and its
# own, so the user tokens freva-rest sends can be exchanged for jobgate's.
# Through the admin API, so the realm in dev-env/config stays as it is.
# Safe to run again.
set -eu

KEYCLOAK=${KEYCLOAK_HOST:-localhost:8080}
API="http://$KEYCLOAK/admin/realms/freva"

until curl -sf -o /dev/null "http://$KEYCLOAK/realms/freva/.well-known/openid-configuration"; do
    sleep 2
done
TOKEN=$(curl -sf -d grant_type=password -d client_id=admin-cli \
    -d "username=${KEYCLOAK_ADMIN:-keycloak}" -d "password=${KEYCLOAK_ADMIN_PASSWORD:-secret}" \
    "http://$KEYCLOAK/realms/master/protocol/openid-connect/token" | jq -r .access_token)
auth="Authorization: Bearer $TOKEN"

audience='{"name": "jobgate audience", "protocol": "openid-connect",
  "protocolMapper": "oidc-audience-mapper",
  "config": {"included.client.audience": "jobgate",
             "access.token.claim": "true", "id.token.claim": "false"}}'

if [ "$(curl -sf -H "$auth" "$API/clients?clientId=jobgate" | jq length)" = 0 ]; then
    curl -sf -H "$auth" -H "Content-Type: application/json" -X POST "$API/clients" -d "{
      \"clientId\": \"jobgate\", \"enabled\": true, \"publicClient\": false,
      \"secret\": \"jobgate-secret\", \"standardFlowEnabled\": false,
      \"directAccessGrantsEnabled\": false,
      \"attributes\": {\"standard.token.exchange.enabled\": \"true\"},
      \"protocolMappers\": [$audience]}"
    echo "keycloak: created the client jobgate"
fi

freva=$(curl -sf -H "$auth" "$API/clients?clientId=freva" | jq -r '.[0].id')
mappers=$(curl -sf -H "$auth" "$API/clients/$freva/protocol-mappers/models")
if ! echo "$mappers" | jq -e '.[] | select(.name == "jobgate audience")' >/dev/null; then
    curl -sf -H "$auth" -H "Content-Type: application/json" -X POST \
        "$API/clients/$freva/protocol-mappers/models" -d "$audience"
    echo "keycloak: freva's tokens now carry jobgate as audience"
fi
