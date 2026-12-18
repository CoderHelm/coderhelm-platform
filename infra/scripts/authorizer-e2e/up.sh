#!/bin/bash
# The gateway's authorizer, end to end in a real API Gateway: a throwaway HTTP
# API with the authorizer (the gateway's own binary, AUTHORIZER_MODE) set up as
# infra/lib/api-stack.ts synthesizes it, and a stand-in backend that answers
# what reached it and checks a GitHub signature as the gateway does. Every
# name starts with apigw8-probe; down.sh deletes it all. Use any account whose
# credentials are in the environment (AWS_PROFILE), never an install's.
#
#   bash scripts/rust-build.sh /tmp/out
#   GATEWAY_ZIP=/tmp/out/gateway.zip bash infra/scripts/authorizer-e2e/up.sh
#   python3 infra/scripts/authorizer-e2e/e2e.py 200    # the cases, then latency over 200 requests
#   bash infra/scripts/authorizer-e2e/down.sh
set -euo pipefail
export AWS_REGION=${AWS_REGION:-us-east-1} AWS_PAGER=""
D=$(cd "$(dirname "$0")" && pwd)
P=apigw8-probe
ACCT=$(aws sts get-caller-identity --query Account --output text)
STATE=$D/state; mkdir -p "$STATE"
(cd "$D/backend" && rm -f "$STATE/backend.zip" && zip -q -X "$STATE/backend.zip" index.mjs)

# Throwaway signing secret (never printed) and API key, both invented here.
python3 -I - "$STATE" <<'EOF'
import sys, os, json, secrets, base64, hashlib, string, random
d = sys.argv[1]
jwt_secret = secrets.token_urlsafe(48)
kid = "".join(random.SystemRandom().choice(string.ascii_lowercase + string.digits) for _ in range(26))
key = "chk_%s_%s" % (kid, base64.urlsafe_b64encode(secrets.token_bytes(32)).decode().rstrip("="))
json.dump({"jwt_secret": jwt_secret}, open(os.path.join(d, "secret.json"), "w"))
json.dump({"id": kid, "token": key, "hash": hashlib.sha256(key.encode()).hexdigest()}, open(os.path.join(d, "apikey.json"), "w"))
open(os.path.join(d, "webhook_secret"), "w").write(secrets.token_hex(20))
EOF

SECRET_ARN=$(aws secretsmanager create-secret --name "$P/secrets" --secret-string "file://$STATE/secret.json" --query ARN --output text)
aws dynamodb create-table --table-name "$P-settings" --billing-mode PAY_PER_REQUEST \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE >/dev/null
aws dynamodb wait table-exists --table-name "$P-settings"
python3 -I - "$STATE" > "$STATE/item.json" <<'EOF'
import sys, json
k = json.load(open(sys.argv[1] + "/apikey.json"))
data = {"id": k["id"], "team_id": "TEAM#t-probe", "name": "probe", "hash": k["hash"], "scopes": ["view"],
        "created_by": "USER#u-probe", "created_by_name": "Probe", "created_at": "2026-12-17T00:00:00Z",
        "rate_limit_per_minute": 600, "hint": "chk_probe...xxxx"}
print(json.dumps({"pk": {"S": "API_KEY#" + k["id"]}, "sk": {"S": "API_KEY"}, "data": {"S": json.dumps(data)}}))
EOF
aws dynamodb put-item --table-name "$P-settings" --item "file://$STATE/item.json"

ROLE_ARN=$(aws iam create-role --role-name "$P-role" --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}' --query Role.Arn --output text)
aws iam attach-role-policy --role-name "$P-role" --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam put-role-policy --role-name "$P-role" --policy-name probe --policy-document "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"secretsmanager:GetSecretValue\",\"Resource\":\"$SECRET_ARN\"},{\"Effect\":\"Allow\",\"Action\":\"dynamodb:GetItem\",\"Resource\":\"arn:aws:dynamodb:$AWS_REGION:$ACCT:table/$P-settings\"}]}"
sleep 12  # the new role reaching Lambda

AUTH_ARN=$(aws lambda create-function --function-name "$P-authorizer" --runtime provided.al2023 --architectures arm64 \
  --handler bootstrap --memory-size 512 --timeout 10 --role "$ROLE_ARN" --zip-file "fileb://${GATEWAY_ZIP:?GATEWAY_ZIP: the gateway.zip scripts/rust-build.sh makes}" \
  --environment "Variables={AUTHORIZER_MODE=true,SECRETS_NAME=$P/secrets,SETTINGS_TABLE_NAME=$P-settings,RUST_LOG=info}" \
  --query FunctionArn --output text)
BACK_ARN=$(aws lambda create-function --function-name "$P-backend" --runtime nodejs22.x --architectures arm64 \
  --handler index.handler --memory-size 512 --timeout 10 --role "$ROLE_ARN" --zip-file "fileb://$STATE/backend.zip" \
  --environment "Variables={WEBHOOK_SECRET=$(cat "$STATE/webhook_secret")}" --query FunctionArn --output text)
aws lambda wait function-active-v2 --function-name "$P-authorizer"
aws lambda wait function-active-v2 --function-name "$P-backend"

API=$(aws apigatewayv2 create-api --name "$P-api" --protocol-type HTTP --query ApiId --output text)
echo "$API" > "$STATE/api_id"
INTEG=$(aws apigatewayv2 create-integration --api-id "$API" --integration-type AWS_PROXY --integration-uri "$BACK_ARN" --payload-format-version 2.0 --query IntegrationId --output text)
URI="arn:aws:apigateway:$AWS_REGION:lambda:path/2015-03-31/functions/$AUTH_ARN/invocations"
# As infra/lib/api-stack.ts synthesizes them (infra/test/security-hub.test.ts checks those).
CRED=$(aws apigatewayv2 create-authorizer --api-id "$API" --name "$P-credential" --authorizer-type REQUEST --authorizer-uri "$URI" \
  --authorizer-payload-format-version 2.0 --enable-simple-responses --authorizer-result-ttl-in-seconds 0 \
  --cli-input-json '{"IdentitySource":[]}' --query AuthorizerId --output text)  # no identity source: the CLI takes the empty list only as JSON
SIG=$(aws apigatewayv2 create-authorizer --api-id "$API" --name "$P-signature-github" --authorizer-type REQUEST --authorizer-uri "$URI" \
  --authorizer-payload-format-version 2.0 --enable-simple-responses --authorizer-result-ttl-in-seconds 0 \
  --identity-source '$request.header.X-Hub-Signature-256' --query AuthorizerId --output text)
OIDC=$(aws apigatewayv2 create-authorizer --api-id "$API" --name "$P-github-oidc" --authorizer-type JWT \
  --identity-source '$request.header.Authorization' \
  --jwt-configuration Audience=coderhelm,Issuer=https://token.actions.githubusercontent.com --query AuthorizerId --output text)

route() { # <route key> <NONE|CUSTOM|JWT> [authorizer id]
  if [ "$2" = NONE ]; then
    aws apigatewayv2 create-route --api-id "$API" --route-key "$1" --target "integrations/$INTEG" >/dev/null
  else
    aws apigatewayv2 create-route --api-id "$API" --route-key "$1" --target "integrations/$INTEG" --authorization-type "$2" --authorizer-id "$3" >/dev/null
  fi
}
route 'GET /api/{proxy+}' CUSTOM "$CRED"
route 'POST /api/{proxy+}' CUSTOM "$CRED"
route 'GET /api/me' CUSTOM "$CRED"
route 'POST /mcp' CUSTOM "$CRED"
route 'POST /webhooks/github' CUSTOM "$SIG"
route 'GET /webhooks/ci/{proxy+}' JWT "$OIDC"
route 'GET /openapi.json' NONE
route 'GET /api/runner/install.sh' NONE
aws apigatewayv2 create-stage --api-id "$API" --stage-name '$default' --auto-deploy >/dev/null

aws lambda add-permission --function-name "$P-backend" --statement-id api --action lambda:InvokeFunction \
  --principal apigateway.amazonaws.com --source-arn "arn:aws:execute-api:$AWS_REGION:$ACCT:$API/*" >/dev/null
aws lambda add-permission --function-name "$P-authorizer" --statement-id authorizers --action lambda:InvokeFunction \
  --principal apigateway.amazonaws.com --source-arn "arn:aws:execute-api:$AWS_REGION:$ACCT:$API/authorizers/*" >/dev/null
echo "https://$API.execute-api.$AWS_REGION.amazonaws.com" > "$STATE/url"
cat "$STATE/url"
