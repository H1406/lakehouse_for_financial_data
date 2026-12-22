# Generated secrets go to Parameter Store through write-only arguments: they never enter the Terraform state.
# To rotate one, change it in Parameter Store (docs/OPERATIONS.md), not here.
locals {
  generated = toset(["POSTGRES_PASSWORD", "AIRFLOW_DB_PASSWORD", "ICEBERG_CATALOG_PASSWORD", "ETL_WRITER_PASSWORD",
    "DBT_PASSWORD", "GRAFANA_RO_PASSWORD", "AGENT_RO_PASSWORD", "AGENT_RW_PASSWORD", "PII_ADMIN_PASSWORD",
  "APP_RW_PASSWORD", "PII_HMAC_SECRET", "GRAFANA_ADMIN_PASSWORD", "WEB_ADMIN_PASSWORD", "AIRFLOW_JWT_SECRET"])
}

ephemeral "random_password" "gen" {
  for_each = local.generated
  length   = 28
  special  = false # used inside URLs and DSNs
}

resource "aws_ssm_parameter" "gen" {
  for_each         = local.generated
  name             = "${local.params}/${each.key}"
  type             = "SecureString"
  value_wo         = ephemeral.random_password.gen[each.key].result
  value_wo_version = 1
}

# Read the stored value back, so a retried apply can never give RDS a different password than Parameter Store.
ephemeral "aws_ssm_parameter" "pg" { arn = aws_ssm_parameter.gen["POSTGRES_PASSWORD"].arn }

resource "aws_db_subnet_group" "pg" {
  name       = "lakehouse"
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_db_instance" "pg" {
  identifier                 = "lakehouse"
  engine                     = "postgres"
  engine_version             = "16.16"
  instance_class             = "db.t4g.micro"
  allocated_storage          = 20
  storage_type               = "gp3"
  storage_encrypted          = true
  username                   = "postgres" # the setup SQL expects this name
  password_wo                = ephemeral.aws_ssm_parameter.pg.value
  password_wo_version        = 1
  db_subnet_group_name       = aws_db_subnet_group.pg.name
  vpc_security_group_ids     = [aws_security_group.db.id]
  publicly_accessible        = false
  multi_az                   = false
  backup_retention_period    = var.db_backup_days
  backup_window              = "18:00-18:30" # 01:00 Vietnam time
  maintenance_window         = "sun:19:00-sun:19:30"
  auto_minor_version_upgrade = false
  copy_tags_to_snapshot      = true
  skip_final_snapshot        = true # nightly pg_dump to S3 is the copy that survives a destroy
}

variable "db_backup_days" {
  type    = number
  default = 1 # the free plan refuses 7 (FreeTierRestrictionError); raise it after upgrading
}
