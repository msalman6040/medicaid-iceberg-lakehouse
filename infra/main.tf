data "aws_caller_identity" "current" {}

locals {
  bucket     = "${var.name}-${data.aws_caller_identity.current.account_id}"
  namespaces = ["bronze", "silver", "gold", "ref"]
}

# ------------------------------------------------------------------ storage
resource "aws_s3_bucket" "lake" {
  bucket = local.bucket
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 30
    }
  }

  rule {
    id     = "landing-to-infrequent-access"
    status = "Enabled"
    filter {
      prefix = "landing/"
    }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }
}

# ------------------------------------------------------------------ catalog
resource "aws_glue_catalog_database" "ns" {
  for_each     = toset(local.namespaces)
  name         = each.key
  location_uri = "s3://${aws_s3_bucket.lake.bucket}/warehouse/${each.key}.db"
}

# ------------------------------------------------------------------ query: Athena (Trino engine)
resource "aws_athena_workgroup" "analytics" {
  name          = "${var.name}-analytics"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# ------------------------------------------------------------------ compute: EMR Serverless Spark
resource "aws_emrserverless_application" "spark" {
  name          = "${var.name}-spark"
  release_label = "emr-7.2.0"
  type          = "spark"

  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 5
  }

  maximum_capacity {
    cpu    = "16 vCPU"
    memory = "64 GB"
  }
}

data "aws_iam_policy_document" "emr_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "spark_job" {
  name               = "${var.name}-spark-job"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

data "aws_iam_policy_document" "spark_job" {
  statement {
    sid       = "LakeBucket"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    sid = "GlueCatalog"
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable", "glue:GetPartitions",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "spark_job" {
  name   = "lake-access"
  role   = aws_iam_role.spark_job.id
  policy = data.aws_iam_policy_document.spark_job.json
}

# ------------------------------------------------------------------ BI: Redshift Serverless (optional)
resource "aws_redshiftserverless_namespace" "bi" {
  count                 = var.enable_redshift ? 1 : 0
  namespace_name        = "${var.name}-bi"
  db_name               = "analytics"
  admin_username        = "lake_admin"
  manage_admin_password = true
}

resource "aws_redshiftserverless_workgroup" "bi" {
  count          = var.enable_redshift ? 1 : 0
  namespace_name = aws_redshiftserverless_namespace.bi[0].namespace_name
  workgroup_name = "${var.name}-bi"
  base_capacity  = var.redshift_base_capacity
}
