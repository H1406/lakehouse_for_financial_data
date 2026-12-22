# --- the host: what every container can do through the instance role ---
resource "aws_iam_role" "host" {
  name = "lakehouse-host"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ec2.amazonaws.com" } }]
  })
}

resource "aws_iam_instance_profile" "host" {
  name = "lakehouse-host"
  role = aws_iam_role.host.name
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.host.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "host" {
  name = "lakehouse"
  role = aws_iam_role.host.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = aws_s3_bucket.lake.arn },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      Resource = "${aws_s3_bucket.lake.arn}/*" },
      { Effect = "Allow", Action = ["ssm:GetParametersByPath"], Resource = [
        "arn:aws:ssm:${local.region}:${local.account}:parameter${local.params}",
      "arn:aws:ssm:${local.region}:${local.account}:parameter${local.params}/*"] },
      { Effect = "Allow", Action = "ecr:GetAuthorizationToken", Resource = "*" },
      { Effect = "Allow", Action = ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer", "ecr:BatchCheckLayerAvailability"],
      Resource = [for r in aws_ecr_repository.app : r.arn] },
      { Effect = "Allow", Action = "sns:Publish", Resource = aws_sns_topic.alerts.arn },
      { Effect = "Allow", Action = "cloudwatch:PutMetricData", Resource = "*",
      Condition = { StringEquals = { "cloudwatch:namespace" = "Lakehouse" } } },
    ]
  })
}

# --- GitHub Actions: no stored key; may only push images and run the deploy document ---
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "ci" {
  name = "lakehouse-ci"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow", Action = "sts:AssumeRoleWithWebIdentity"
      Principal = { Federated = aws_iam_openid_connect_provider.github.arn }
      Condition = { StringEquals = {
        "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        # Only jobs in the `prod` environment, which needs manual approval. A fork or PR gets another subject.
        "token.actions.githubusercontent.com:sub" = "repo:${var.github_repo}:environment:prod"
      } }
    }]
  })
}

resource "aws_iam_role_policy" "ci" {
  name = "deploy"
  role = aws_iam_role.ci.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = "ecr:GetAuthorizationToken", Resource = "*" },
      { Effect = "Allow", Action = ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer",
        "ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload", "ecr:PutImage", "ecr:DescribeImages"],
      Resource = [for r in aws_ecr_repository.app : r.arn] },
      { Effect = "Allow", Action = "s3:PutObject", Resource = "${aws_s3_bucket.lake.arn}/deploy/*" },
      { Effect = "Allow", Action = "ssm:SendCommand", Resource = [aws_ssm_document.deploy.arn, aws_instance.host.arn] },
      { Effect = "Allow", Action = ["ssm:GetCommandInvocation", "ssm:DescribeInstanceInformation", "ec2:DescribeInstances"],
      Resource = "*" },
      { Effect = "Allow", Action = "ec2:StartInstances", Resource = aws_instance.host.arn },
    ]
  })
}

resource "aws_ssm_document" "deploy" {
  name            = "lakehouse-deploy"
  document_type   = "Command"
  document_format = "YAML"
  content = yamlencode({
    schemaVersion = "2.2"
    description   = "Fetch a release bundle and run its deploy script"
    parameters    = { Sha = { type = "String", allowedPattern = "^[0-9a-f]{40}$" } }
    mainSteps = [{
      action = "aws:runShellScript", name = "deploy"
      inputs = { timeoutSeconds = "1500", runCommand = [
        "set -eu", "d=/opt/lakehouse/releases/{{ Sha }}", "mkdir -p $d",
        "aws s3 cp --only-show-errors s3://${var.lake_bucket}/deploy/{{ Sha }}.tgz /tmp/release.tgz",
        "tar xzf /tmp/release.tgz -C $d", "bash $d/scripts/deploy.sh {{ Sha }}",
      ] }
    }]
  })
}
