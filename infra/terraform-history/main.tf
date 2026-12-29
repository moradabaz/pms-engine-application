terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region              = var.aws_region
  allowed_account_ids = [var.aws_account_id]
}

resource "aws_s3_bucket" "history" {
  bucket_prefix = "pms-demo-history-"
  force_destroy = false
  tags = {
    Application = "pms-demo"
    Purpose     = "price-history"
  }
}

resource "aws_s3_bucket_public_access_block" "history" {
  bucket                  = aws_s3_bucket.history.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "history" {
  bucket = aws_s3_bucket.history.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "history" {
  bucket = aws_s3_bucket.history.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

data "aws_iam_policy_document" "bucket" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    resources = [aws_s3_bucket.history.arn, "${aws_s3_bucket.history.arn}/*"]
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "history" {
  bucket = aws_s3_bucket.history.id
  policy = data.aws_iam_policy_document.bucket.json
}

# This policy is only a document to review; it is not attached automatically.
data "aws_iam_policy_document" "consumer_access" {
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.history.arn]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.history.arn}/warehouse/*"]
  }
}

data "aws_iam_policy_document" "consumer_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = [var.history_trusted_principal_arn]
    }
  }
}

resource "aws_iam_role" "consumer" {
  name                 = "pms-demo-history-writer"
  assume_role_policy   = data.aws_iam_policy_document.consumer_trust.json
  description          = "Demo history writer with access limited to its S3 warehouse"
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "consumer" {
  name   = "warehouse-access"
  role   = aws_iam_role.consumer.id
  policy = data.aws_iam_policy_document.consumer_access.json
}

# Only PostgreSQL demo backups expire. Iceberg data/metadata and history test
# prefixes are deliberately outside these filters.
resource "aws_s3_bucket_lifecycle_configuration" "history_backups" {
  bucket     = aws_s3_bucket.history.id
  depends_on = [aws_s3_bucket_versioning.history]

  rule {
    id     = "expire-pms-postgres-backups"
    status = "Enabled"
    filter {
      prefix = "warehouse/backups/postgres/"
    }
    expiration {
      days = 7
    }
    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  rule {
    id     = "remove-expired-pms-backup-delete-markers"
    status = "Enabled"
    filter {
      prefix = "warehouse/backups/postgres/"
    }
    expiration {
      expired_object_delete_marker = true
    }
  }
}
