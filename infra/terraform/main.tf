terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
}

provider "aws" {
  region = var.regiao
  default_tags {
    tags = {
      projeto       = "saldo-contrato"
      dominio       = "financeiro-contabilidade"
      owner         = "squad-contabil"
      classificacao = "confidencial-regulatorio"
    }
  }
}

data "aws_caller_identity" "atual" {}

locals {
  prefixo     = "${var.projeto}-${var.ambiente}"
  bucket_lake = "${local.prefixo}-lake-${data.aws_caller_identity.atual.account_id}"
  bucket_code = "${local.prefixo}-code-${data.aws_caller_identity.atual.account_id}"
}

# ---------------------------------------------------------------------------
# Armazenamento
# ---------------------------------------------------------------------------
resource "aws_kms_key" "lake" {
  description         = "Chave do data lake (dado regulatório confidencial)"
  enable_key_rotation = true
}

resource "aws_s3_bucket" "lake" {
  bucket = local.bucket_lake
}

resource "aws_s3_bucket" "code" {
  bucket = local.bucket_code
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lake.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Necessário para o EventBridge receber "Object Created" (gatilho do pipeline).
resource "aws_s3_bucket_notification" "lake" {
  bucket      = aws_s3_bucket.lake.id
  eventbridge = true
}

# Retenção: 5 anos quente + 10 anos frio (ver premissa sobre ambiguidade no docs/03).
# Atenção: em tabela Iceberg o tiering por lifecycle só é seguro para arquivos de partições
# antigas que não serão reescritas; expiração de snapshots é feita pelo próprio Iceberg.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "tiering-warehouse"
    status = "Enabled"
    filter { prefix = "warehouse/" }
    transition {
      days          = 1825 # 5 anos
      storage_class = "GLACIER_IR"
    }
    expiration { days = 5475 } # 15 anos (5 hot + 10 cold)
  }
  rule {
    id     = "landing-curta"
    status = "Enabled"
    filter { prefix = "landing/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }
}

# ---------------------------------------------------------------------------
# Glue Data Catalog: um database por camada (namespace Iceberg)
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_database" "camadas" {
  for_each    = toset(["ref", "bronze", "silver", "gold"])
  name        = each.key
  description = "Camada ${each.key} do pipeline de saldo por contrato"
}
