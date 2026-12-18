#!/bin/bash
# Deletes everything up.sh made (the same account: AWS_PROFILE).
export AWS_REGION=${AWS_REGION:-us-east-1} AWS_PAGER=""
D=$(cd "$(dirname "$0")" && pwd)
P=apigw8-probe
[ -f "$D/state/api_id" ] && aws apigatewayv2 delete-api --api-id "$(cat "$D/state/api_id")"
for f in authorizer backend; do aws lambda delete-function --function-name "$P-$f"; aws logs delete-log-group --log-group-name "/aws/lambda/$P-$f" 2>/dev/null; done
aws iam delete-role-policy --role-name "$P-role" --policy-name probe
aws iam detach-role-policy --role-name "$P-role" --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam delete-role --role-name "$P-role"
aws dynamodb delete-table --table-name "$P-settings" >/dev/null
aws secretsmanager delete-secret --secret-id "$P/secrets" --force-delete-without-recovery >/dev/null
rm -rf "$D/state"
echo "deleted"
