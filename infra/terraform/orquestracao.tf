# ---------------------------------------------------------------------------
# Alertas
# ---------------------------------------------------------------------------
resource "aws_sns_topic" "alertas" {
  name              = "${local.prefixo}-alertas"
  kms_master_key_id = "alias/aws/sns"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alertas.arn
  protocol  = "email"
  endpoint  = var.email_alertas
}

# ---------------------------------------------------------------------------
# Lock do pipeline (uma execução por vez)
# ---------------------------------------------------------------------------
# O saldo é acumulado e os intervalos de reprocessamento se sobrepõem: duas execuções em
# paralelo poderiam gravar o mesmo dia a partir de snapshots diferentes. max_concurrent_runs do
# Glue protege só o mesmo job; o lock protege o pipeline inteiro.
resource "aws_dynamodb_table" "lock" {
  name         = "${local.prefixo}-lock"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  server_side_encryption { enabled = true }
}

# ---------------------------------------------------------------------------
# Step Functions
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "sfn_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "sfn" {
  name               = "${local.prefixo}-sfn"
  assume_role_policy = data.aws_iam_policy_document.sfn_assume.json
}

data "aws_iam_policy_document" "sfn" {
  statement {
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = [for j in aws_glue_job.pipeline : j.arn]
  }
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alertas.arn]
  }
  statement {
    actions   = ["dynamodb:PutItem", "dynamodb:DeleteItem"]
    resources = [aws_dynamodb_table.lock.arn]
  }
}

resource "aws_iam_role_policy" "sfn" {
  role   = aws_iam_role.sfn.id
  policy = data.aws_iam_policy_document.sfn.json
}

resource "aws_sfn_state_machine" "pipeline" {
  name     = "${local.prefixo}-pipeline"
  role_arn = aws_iam_role.sfn.arn
  definition = templatefile("${path.module}/../stepfunctions/pipeline_saldo.asl.json", {
    bucket_lake = local.bucket_lake
    job_bronze  = aws_glue_job.pipeline["bronze"].name
    job_silver  = aws_glue_job.pipeline["silver"].name
    job_gold    = aws_glue_job.pipeline["gold"].name
    topico_sns  = aws_sns_topic.alertas.arn
    tabela_lock = aws_dynamodb_table.lock.name
  })
}

# ---------------------------------------------------------------------------
# Gatilho: chegada do marcador _SUCCESS do lote na landing
# (orientado a evento, e não a relógio: começa assim que o dado está completo)
# ---------------------------------------------------------------------------
resource "aws_cloudwatch_event_rule" "lote_disponivel" {
  name = "${local.prefixo}-lote-disponivel"
  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [local.bucket_lake] }
      object = { key = [{ wildcard = "landing/fin_contabilidade/dt_processamento=*/_SUCCESS" }] }
    }
  })
}

data "aws_iam_policy_document" "events_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "events" {
  name               = "${local.prefixo}-events"
  assume_role_policy = data.aws_iam_policy_document.events_assume.json
}

resource "aws_iam_role_policy" "events" {
  role = aws_iam_role.events.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "states:StartExecution", Resource = aws_sfn_state_machine.pipeline.arn }]
  })
}

resource "aws_cloudwatch_event_target" "sfn" {
  rule     = aws_cloudwatch_event_rule.lote_disponivel.name
  arn      = aws_sfn_state_machine.pipeline.arn
  role_arn = aws_iam_role.events.arn
}

# ---------------------------------------------------------------------------
# Alarme de falha. O alarme de "SLA em risco" (nenhum sucesso até 05:00 BRT) depende de
# uma checagem agendada (EventBridge Scheduler + consulta à SFN); ver docs/04.
# ---------------------------------------------------------------------------
resource "aws_cloudwatch_metric_alarm" "falha" {
  alarm_name          = "${local.prefixo}-execucao-falhou"
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = aws_sfn_state_machine.pipeline.arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  threshold           = 1
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alertas.arn]
}
