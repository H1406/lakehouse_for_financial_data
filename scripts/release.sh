#!/usr/bin/env bash
# Build one commit for amd64, push it to ECR and deploy it. Used by you and by .github/workflows/deploy.yml alike.
#   scripts/release.sh [commit]      BUILD_ONLY=1 stops before the deploy
set -euo pipefail
export AWS_REGION=ap-southeast-1 AWS_PAGER=""
cd "$(git rev-parse --show-toplevel)"
SHA=$(git rev-parse "${1:-HEAD}^{commit}")
BUCKET=${LAKE_BUCKET:-lakehouse-h1406-lake}
REGISTRY=$(aws sts get-caller-identity --query Account --output text).dkr.ecr.$AWS_REGION.amazonaws.com
aws ecr get-login-password | docker login --username AWS --password-stdin "$REGISTRY" >/dev/null

build() { # from `git archive`, so the image holds exactly the commit and never a local file such as .env
  local repo=$REGISTRY/lakehouse/$1
  if aws ecr describe-images --repository-name "lakehouse/$1" --image-ids "imageTag=$SHA" >/dev/null 2>&1; then
    echo "$1: already pushed"; return
  fi
  git archive "$SHA" | docker buildx build --platform linux/amd64 --provenance=false -f "docker/$1.Dockerfile" \
    -t "$repo:$SHA" ${CACHE_ARGS:-} --push --quiet -
}
for image in web iceberg-rest producer spark-stream agents airflow; do echo "== $image"; build "$image"; done
git archive --format=tgz "$SHA" infra scripts | aws s3 cp --only-show-errors - "s3://$BUCKET/deploy/$SHA.tgz"
[ -n "${BUILD_ONLY:-}" ] && exit 0

ID=$(aws ec2 describe-instances --filters Name=tag:Name,Values=lakehouse Name=instance-state-name,Values=running,stopped,stopping,pending \
  --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [ "$(aws ec2 describe-instances --instance-ids "$ID" --query 'Reservations[0].Instances[0].State.Name' --output text)" != running ]; then
  echo "starting the server"; aws ec2 start-instances --instance-ids "$ID" >/dev/null
fi
until [ "$(aws ssm describe-instance-information --filters "Key=InstanceIds,Values=$ID" --query 'InstanceInformationList[0].PingStatus' --output text)" = Online ]; do sleep 5; done
CMD=$(aws ssm send-command --instance-ids "$ID" --document-name lakehouse-deploy --parameters "Sha=$SHA" --query Command.CommandId --output text)
echo "deploying $SHA (command $CMD)"
while :; do
  sleep 10
  STATUS=$(aws ssm get-command-invocation --instance-id "$ID" --command-id "$CMD" --query Status --output text)
  case $STATUS in Pending|InProgress|Delayed) ;; *) break;; esac
done
aws ssm get-command-invocation --instance-id "$ID" --command-id "$CMD" --query StandardOutputContent --output text | tail -40
[ "$STATUS" = Success ] || { aws ssm get-command-invocation --instance-id "$ID" --command-id "$CMD" --query StandardErrorContent --output text | tail -20; echo "deploy $STATUS"; exit 1; }
