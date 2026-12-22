data "aws_ssm_parameter" "ubuntu" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

resource "aws_instance" "host" {
  ami                    = data.aws_ssm_parameter.ubuntu.insecure_value
  instance_type          = "m7i-flex.large"
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.host.id]
  iam_instance_profile   = aws_iam_instance_profile.host.name
  user_data              = file("${path.module}/user_data.sh")
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2 # containers sit one network hop behind the host
  }
  root_block_device {
    volume_size = 50
    volume_type = "gp3"
    encrypted   = true
  }
  volume_tags = { Name = "lakehouse", project = "lakehouse" }
  tags        = { Name = "lakehouse" }
  lifecycle { ignore_changes = [ami, user_data] } # a newer AMI must not replace a running server
}

resource "aws_eip" "host" {
  domain = "vpc"
  tags   = { Name = "lakehouse" }
}

resource "aws_eip_association" "host" {
  instance_id   = aws_instance.host.id
  allocation_id = aws_eip.host.id
}

# Facts the deploy script needs, next to the secrets, so one call fetches the whole environment.
resource "aws_ssm_parameter" "plain" {
  for_each = {
    PG_HOST          = aws_db_instance.pg.address
    LAKE_BUCKET      = aws_s3_bucket.lake.id
    S3_REGION        = local.region
    REGISTRY         = "${local.account}.dkr.ecr.${local.region}.amazonaws.com"
    PUBLIC_IP        = aws_eip.host.public_ip
    ALERTS_TOPIC_ARN = aws_sns_topic.alerts.arn
    WEB_ADMIN_USER   = "admin"
  }
  name  = "${local.params}/${each.key}"
  type  = "String"
  value = each.value
}
