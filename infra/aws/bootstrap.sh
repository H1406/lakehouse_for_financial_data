#!/usr/bin/env bash
# One-time: the versioned bucket that holds Terraform state (Terraform cannot create its own backend).
set -euo pipefail
B=lakehouse-h1406-tfstate R=ap-southeast-1
aws s3api head-bucket --bucket "$B" 2>/dev/null || aws s3api create-bucket --bucket "$B" --region "$R" \
  --create-bucket-configuration "LocationConstraint=$R" >/dev/null
aws s3api put-bucket-versioning --bucket "$B" --versioning-configuration Status=Enabled
aws s3api put-public-access-block --bucket "$B" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-tagging --bucket "$B" --tagging 'TagSet=[{Key=project,Value=lakehouse}]'
