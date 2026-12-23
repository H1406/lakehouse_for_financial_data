terraform {
  required_version = ">= 1.11" # write-only arguments keep secrets out of the state file
  required_providers {
    aws    = { source = "hashicorp/aws", version = "6.75.0" }
    random = { source = "hashicorp/random", version = "3.9.1" }
  }
  backend "s3" {
    bucket       = "lakehouse-h1406-tfstate"
    key          = "prod.tfstate"
    region       = "ap-southeast-1"
    encrypt      = true
    use_lockfile = true # S3-native locking, no DynamoDB table
  }
}

provider "aws" {
  region = "ap-southeast-1"
  default_tags { tags = { project = "lakehouse" } }
}

data "aws_caller_identity" "me" {}
data "aws_region" "here" {}
data "aws_availability_zones" "up" { state = "available" }

locals {
  account = data.aws_caller_identity.me.account_id
  region  = data.aws_region.here.region
  params  = "/lakehouse/prod"
  images  = ["airflow", "agents", "web", "iceberg-rest", "producer", "spark-stream"]
}

variable "lake_bucket" {
  type    = string
  default = "lakehouse-h1406-lake"
}

variable "github_repo" {
  type    = string
  default = "H1406/lakehouse_for_financial_data"
}

variable "alert_email" {
  description = "Receives alarms and budget alerts. Empty = topic exists, nobody subscribed. AWS sends a confirmation mail."
  type        = string
  default     = ""
}

variable "credit_usd" {
  description = "AWS credits left when the budget was created; alerts fire at 25/50/75/90 % of it."
  type        = number
  default     = 141
}

variable "schedule_enabled" {
  description = "true = building phase (05:30-11:00 Vietnam time, 23:30 safety stop). false = 24/7."
  type        = bool
  default     = true
}

output "public_ip" { value = aws_eip.host.public_ip }
output "instance_id" { value = aws_instance.host.id }
output "db_host" { value = aws_db_instance.pg.address }
output "registry" { value = "${local.account}.dkr.ecr.${local.region}.amazonaws.com" }
output "ci_role_arn" { value = aws_iam_role.ci.arn }
