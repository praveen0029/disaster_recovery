#!/usr/bin/env bash
# Grant account_admin role to Databricks SPs and admin user via SCIM API.
# Args: <account_id> <primary_app_id> <secondary_app_id> <admin_user_email>
set -euo pipefail

ACCOUNT_ID="$1"
PRIMARY_APP_ID="$2"
SECONDARY_APP_ID="$3"
ADMIN_USER="$4"

BASE="https://accounts.azuredatabricks.net/api/2.0/accounts/${ACCOUNT_ID}/scim/v2"

echo "Getting Azure AD token for Databricks..."
TOKEN=$(az account get-access-token \
  --resource 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d \
  --query accessToken -o tsv 2>&1)

if [ -z "$TOKEN" ]; then
  echo "ERROR: Failed to get Azure AD token. Run 'az login' first."
  exit 1
fi
echo "Token acquired."

PATCH_BODY='{"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],"Operations":[{"op":"add","value":{"roles":[{"value":"account_admin"}]}}]}'

grant_admin() {
  local type="$1"
  local id="$2"
  if [ -z "$id" ]; then
    echo "WARN: no ID found for $type, skipping"
    return
  fi
  echo "Granting account_admin to $type id=$id ..."
  HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X PATCH "${BASE}/${type}/${id}" \
    -H "Authorization: Bearer ${TOKEN}" \
    -H "Content-Type: application/json" \
    -d "$PATCH_BODY")
  echo "  Response: HTTP $HTTP_CODE"
}

get_sp_id() {
  local app_id="$1"
  local response
  # SCIM filter values must be double-quoted: applicationId eq "value"
  response=$(curl -s "${BASE}/ServicePrincipals?filter=applicationId+eq+%22${app_id}%22" \
    -H "Authorization: Bearer ${TOKEN}")
  echo "  SP lookup response: $response" >&2
  echo "$response" | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    items = d.get('Resources', [])
    print(items[0]['id'] if items else '')
except Exception as e:
    print('', file=sys.stderr)
    print('')
"
}

get_user_id() {
  local email="$1"
  local response
  # SCIM filter values must be double-quoted: userName eq "value"
  response=$(curl -s "${BASE}/Users?filter=userName+eq+%22${email}%22" \
    -H "Authorization: Bearer ${TOKEN}")
  echo "  User lookup response: $response" >&2
  echo "$response" | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    items = d.get('Resources', [])
    print(items[0]['id'] if items else '')
except Exception as e:
    print('', file=sys.stderr)
    print('')
"
}

echo "Looking up primary SP ($PRIMARY_APP_ID)..."
PRIMARY_ID=$(get_sp_id "$PRIMARY_APP_ID")

echo "Looking up secondary SP ($SECONDARY_APP_ID)..."
SECONDARY_ID=$(get_sp_id "$SECONDARY_APP_ID")

echo "Looking up admin user ($ADMIN_USER)..."
USER_ID=$(get_user_id "$ADMIN_USER")

grant_admin "ServicePrincipals" "$PRIMARY_ID"
grant_admin "ServicePrincipals" "$SECONDARY_ID"
grant_admin "Users" "$USER_ID"

echo "Account admin grants complete."
