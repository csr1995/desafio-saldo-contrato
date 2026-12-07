# ---------------------------------------------------------------------------
# IAM do Glue (mínimo necessário)
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${local.prefixo}-glue"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_dados" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    actions   = ["s3:GetObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.code.arn, "${aws_s3_bucket.code.arn}/*"]
  }
  statement {
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.lake.arn]
  }
  statement {
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:CreateDatabase",
      "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "glue_dados" {
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_dados.json
}

# ---------------------------------------------------------------------------
# Jobs Glue 5.1 (Spark 3.5.6 + Iceberg 1.10 = Iceberg V3)
# ---------------------------------------------------------------------------
locals {
  scripts = {
    bronze = "bronze_ingestao.py"
    silver = "silver_qualidade.py"
    gold   = "gold_saldos.py"
  }

  argumentos_comuns = {
    "--ambiente"                         = "aws"
    "--warehouse"                        = "s3://${local.bucket_lake}/warehouse/"
    "--datalake-formats"                 = "iceberg"
    "--conf"                             = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "--extra-py-files"                   = "s3://${local.bucket_code}/libs/saldo_contrato.zip"
    "--enable-metrics"                   = "true"
    "--enable-observability-metrics"     = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${local.bucket_code}/spark-ui/"
    "--enable-auto-scaling"              = "true"
    "--job-language"                     = "python"
  }
}

resource "aws_glue_job" "pipeline" {
  for_each = local.scripts

  name              = "${local.prefixo}-${each.key}"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.1"
  worker_type       = var.jobs[each.key].worker_type
  number_of_workers = var.jobs[each.key].number_of_workers
  timeout           = var.jobs[each.key].timeout_min
  # Retry fica na Step Function (um único lugar de controle, e com distinção entre
  # falha técnica e falha de qualidade). Retry no Glue + na SFN multiplicaria tentativas.
  max_retries     = 0
  execution_class = "STANDARD" # FLEX não serve: dá prioridade baixa e não garante o SLA

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${local.bucket_code}/jobs/${each.value}"
  }

  # Evita duas execuções do mesmo job em paralelo escrevendo o mesmo dia.
  execution_property { max_concurrent_runs = 1 }

  default_arguments = local.argumentos_comuns
}
