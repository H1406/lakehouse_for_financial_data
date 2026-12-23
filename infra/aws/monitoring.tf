resource "aws_sns_topic" "alerts" { name = "lakehouse-alerts" }

resource "aws_sns_topic_policy" "alerts" {
  arn = aws_sns_topic.alerts.arn
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow", Action = "sns:Publish", Resource = aws_sns_topic.alerts.arn
      Principal = { Service = ["budgets.amazonaws.com", "cloudwatch.amazonaws.com"] }
      Condition = { StringEquals = { "aws:SourceAccount" = local.account } }
    }]
  })
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_budgets_budget" "credits" {
  name         = "lakehouse-credits"
  budget_type  = "COST"
  limit_unit   = "USD"
  limit_amount = tostring(var.credit_usd)
  time_unit    = "ANNUALLY"
  cost_types { include_credit = false } # credits would hide the real spend
  dynamic "notification" {
    for_each = [25, 50, 75, 90]
    content {
      comparison_operator       = "GREATER_THAN"
      notification_type         = "ACTUAL"
      threshold                 = notification.value
      threshold_type            = "PERCENTAGE"
      subscriber_sns_topic_arns = [aws_sns_topic.alerts.arn]
    }
  }
}

locals {
  runbooks = "https://github.com/${var.github_repo}/blob/main/runbooks"
  host     = { InstanceId = aws_instance.host.id }
  db       = { DBInstanceIdentifier = aws_db_instance.pg.identifier }
  # name = [namespace, metric, dimensions, statistic, operator, threshold, period s, periods, runbook]
  alarms = {
    host-status    = ["AWS/EC2", "StatusCheckFailed", local.host, "Maximum", ">", 0, 60, 3, "host_down"]
    host-memory    = ["Lakehouse", "mem_used_percent", local.host, "Average", ">", 90, 300, 2, "out_of_memory"]
    host-disk      = ["Lakehouse", "disk_used_percent", merge(local.host, { path = "/", fstype = "ext4" }), "Average", ">", 80, 300, 1, "disk_full"]
    db-storage     = ["AWS/RDS", "FreeStorageSpace", local.db, "Average", "<", 4e9, 300, 1, "disk_full"]
    db-cpu         = ["AWS/RDS", "CPUUtilization", local.db, "Average", ">", 80, 300, 3, "rds_restore"]
    db-connections = ["AWS/RDS", "DatabaseConnections", local.db, "Maximum", ">", 60, 300, 2, "rds_restore"]
    container-oom  = ["Lakehouse", "ContainerOOMKills", local.host, "Sum", ">", 0, 60, 1, "out_of_memory"]
    container-loop = ["Lakehouse", "ContainerRestarts", local.host, "Sum", ">", 2, 3600, 1, "host_down"]
  }
}

resource "aws_cloudwatch_metric_alarm" "a" {
  for_each            = local.alarms
  alarm_name          = "lakehouse-${each.key}"
  alarm_description   = "Runbook: ${local.runbooks}/${each.value[8]}.md"
  namespace           = each.value[0]
  metric_name         = each.value[1]
  dimensions          = each.value[2]
  statistic           = each.value[3]
  comparison_operator = each.value[4] == ">" ? "GreaterThanThreshold" : "LessThanThreshold"
  threshold           = each.value[5]
  period              = each.value[6]
  evaluation_periods  = each.value[7]
  treat_missing_data  = "notBreaching" # the host is stopped on purpose most of the day
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}
