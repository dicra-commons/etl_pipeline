#!/usr/bin/env bash
# Deploy (or update) the DiCRA ETL stack, push the dashboard code, and build the
# container image in CodeBuild. Idempotent, safe to re-run.
#   ./infra/deploy.sh              deploy + build image
#   ./infra/deploy.sh --no-build   deploy only
set -euo pipefail

STACK="${STACK:-dicra-etl}"
export AWS_PROFILE="${AWS_PROFILE:-dicra}"
export AWS_REGION="${AWS_REGION:-ap-south-1}"
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(dirname "$HERE")"

SUBNETS="${SUBNETS:-subnet-08e36c9349cd2b737,subnet-0d954238a950fb961}"  # dicra public 1a/2b
VPC_ID="${VPC_ID:-vpc-09f21975f162c5be7}"
CLUSTER_ARN="${CLUSTER_ARN:-arn:aws:ecs:ap-south-1:123456789012:cluster/dicra-cluster}"

# The dashboard token is generated once and kept out of git.
TOKEN_FILE="$HERE/.dashboard-token"
[ -f "$TOKEN_FILE" ] || openssl rand -hex 20 > "$TOKEN_FILE"
TOKEN="$(tr -d '\n' < "$TOKEN_FILE")"

# A stack that rolled back on its first create can only be replaced, not updated.
STATUS="$(aws cloudformation describe-stacks --stack-name "$STACK" \
  --query 'Stacks[0].StackStatus' --output text 2>/dev/null || true)"
if [ "$STATUS" = "ROLLBACK_COMPLETE" ]; then
  echo "==> $STACK is ROLLBACK_COMPLETE (failed create); deleting before re-creating"
  aws cloudformation delete-stack --stack-name "$STACK"
  aws cloudformation wait stack-delete-complete --stack-name "$STACK"
fi

# Templates over 51,200 bytes must be staged in S3. This bucket is deliberately
# not the stack's own ConfigBucket, which would not exist on a first create.
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
CFN_BUCKET="dicra-etl-cfn-${ACCOUNT}"
aws s3api head-bucket --bucket "$CFN_BUCKET" 2>/dev/null || {
  echo "==> creating template staging bucket $CFN_BUCKET"
  aws s3 mb "s3://$CFN_BUCKET" --region "$AWS_REGION" >/dev/null
  aws s3api put-public-access-block --bucket "$CFN_BUCKET" \
    --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
}

echo "==> stack $STACK in $AWS_REGION"
# Passed explicitly rather than left to the template default: CloudFormation
# only reads a Default when the parameter is first set, so editing the default
# later silently does nothing to a live stack. This must match the prefix in
# era5_thi_pipeline.py / gfs_thi_pipeline.py or every THI upload gets AccessDenied.
THI_PREFIX="${THI_PREFIX:-dicra-dev/livestock_thi}"

aws cloudformation deploy \
  --stack-name "$STACK" \
  --template-file "$HERE/template.yaml" \
  --s3-bucket "$CFN_BUCKET" --s3-prefix templates \
  --capabilities CAPABILITY_IAM \
  --no-fail-on-empty-changeset \
  --parameter-overrides \
      VpcId="$VPC_ID" \
      Subnets="$SUBNETS" \
      ClusterArn="$CLUSTER_ARN" \
      DashboardToken="$TOKEN" \
      ThiPrefix="$THI_PREFIX" \
      EnableGitHubCI="${ENABLE_GITHUB_CI:-true}"   # build and ship :latest on every push to main

out() { aws cloudformation describe-stacks --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }

CONFIG_BUCKET="$(out ConfigBucketName)"
BUILD_PROJECT="$(out BuildProjectName)"

# config: .env + GEE key
if [ -f "$HERE/env.local" ]; then
  echo "==> uploading env.local -> s3://$CONFIG_BUCKET/etl/.env"
  aws s3 cp "$HERE/env.local" "s3://$CONFIG_BUCKET/etl/.env" --sse AES256
fi
if [ -f "$HERE/gee-service-account.json" ]; then
  echo "==> uploading GEE service-account key"
  aws s3 cp "$HERE/gee-service-account.json" \
    "s3://$CONFIG_BUCKET/etl/gee-service-account.json" --sse AES256
fi

# boundary geojsons
# Synced separately from the build source so the image stays small and a
# boundary change does not require an image rebuild.
if [ -d "$ROOT/geojsons" ]; then
  echo "==> syncing boundary geojsons -> s3://$CONFIG_BUCKET/geojsons/"
  aws s3 sync "$ROOT/geojsons" "s3://$CONFIG_BUCKET/geojsons/" \
    --exclude '*.zip' --only-show-errors
fi

# dashboard code
# A bad string patch once inflated page.html to 230MB and broke the live
# dashboard; refuse to ship anything implausible.
PAGE_BYTES=$(wc -c < "$HERE/dashboard/page.html")
if [ "$PAGE_BYTES" -gt 400000 ] || [ "$PAGE_BYTES" -lt 5000 ]; then
  echo "ERROR: page.html is $PAGE_BYTES bytes, which is out of range" >&2
  exit 1
fi

echo "==> pushing dashboard code"
( cd "$HERE/dashboard" && rm -f ../dashboard.zip && zip -q -r ../dashboard.zip index.py page.html login.html )
aws lambda update-function-code --function-name dicra-etl-dashboard \
  --zip-file "fileb://$HERE/dashboard.zip" --output text --query LastModified >/dev/null
rm -f "$HERE/dashboard.zip"

# image
if [ "${1:-}" != "--no-build" ]; then
  echo "==> syncing build source -> s3://$CONFIG_BUCKET/build/source/"
  aws s3 sync "$ROOT" "s3://$CONFIG_BUCKET/build/source/" --delete \
    --exclude '.git/*' --exclude 'infra/.dashboard-token' --exclude 'infra/env.local' \
    --exclude 'infra/gee-service-account.json' --exclude '**/__pycache__/*' \
    --exclude 'geojsons/*' \
    --only-show-errors
  BUILD_ID="$(aws codebuild start-build --project-name "$BUILD_PROJECT" \
              --query 'build.id' --output text)"
  echo "==> build $BUILD_ID started"
  echo "    logs: aws logs tail /dicra/etl/build --follow --profile $AWS_PROFILE"
fi

echo
echo "dashboard : $(out Dashboard)?t=$TOKEN"
echo "config    : s3://$CONFIG_BUCKET/etl/"
echo "image     : $(out EcrRepositoryUri)"
