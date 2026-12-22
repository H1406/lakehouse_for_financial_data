resource "aws_iam_role" "scheduler" {
  name = "lakehouse-scheduler"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "scheduler.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy" "scheduler" {
  name = "start-stop"
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["ec2:StartInstances", "ec2:StopInstances"], Resource = aws_instance.host.arn }]
  })
}

resource "aws_scheduler_schedule" "host" {
  for_each = { # Vietnam time. 05:30-11:00 covers prices (06:00), EDGAR (Sat 09:00) and maintenance (10:00).
    start-morning = ["startInstances", "cron(30 5 * * ? *)"]
    stop-morning  = ["stopInstances", "cron(0 11 * * ? *)"]
    stop-night    = ["stopInstances", "cron(30 23 * * ? *)"] # safety net for evenings started by hand
  }
  name                         = "lakehouse-${each.key}"
  state                        = var.schedule_enabled ? "ENABLED" : "DISABLED"
  schedule_expression          = each.value[1]
  schedule_expression_timezone = "Asia/Ho_Chi_Minh"
  flexible_time_window { mode = "OFF" }
  target {
    arn      = "arn:aws:scheduler:::aws-sdk:ec2:${each.value[0]}"
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ InstanceIds = [aws_instance.host.id] })
  }
}
