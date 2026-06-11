terraform {
  required_version = ">= 1.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # Uncomment and configure backend for remote state storage
  # backend "s3" {
  #   bucket = "your-terraform-state-bucket"
  #   key    = "nyc-taxi-pipeline/terraform.tfstate"
  #   region = "us-east-1"
  # }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "nyc-taxi-pipeline"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

# S3 Bucket for data storage
resource "aws_s3_bucket" "data_bucket" {
  bucket = var.s3_bucket_name

  tags = {
    Name = "nyc-taxi-data-bucket"
  }
}

# S3 Bucket public access block
resource "aws_s3_bucket_public_access_block" "data_bucket_public_access" {
  bucket = aws_s3_bucket.data_bucket.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# S3 Bucket versioning
resource "aws_s3_bucket_versioning" "data_bucket_versioning" {
  bucket = aws_s3_bucket.data_bucket.id
  versioning_configuration {
    status = "Enabled"
  }
}

# S3 Bucket encryption
resource "aws_s3_bucket_server_side_encryption_configuration" "data_bucket_encryption" {
  bucket = aws_s3_bucket.data_bucket.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# S3 Bucket lifecycle policy
resource "aws_s3_bucket_lifecycle_configuration" "data_bucket_lifecycle" {
  bucket = aws_s3_bucket.data_bucket.id

  rule {
    id     = "data_retention"
    status = "Enabled"

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 90
      storage_class = "GLACIER"
    }

    expiration {
      days = 2555 # 7 years
    }
  }
}

# IAM Role for Glue
resource "aws_iam_role" "glue_role" {
  name = "nyc-taxi-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
      }
    ]
  })
}

# IAM Policy for Glue
resource "aws_iam_role_policy" "glue_policy" {
  name = "nyc-taxi-glue-policy"
  role = aws_iam_role.glue_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.data_bucket.arn,
          "${aws_s3_bucket.data_bucket.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = [
          "arn:aws:logs:${var.aws_region}:*:log-group:/aws-glue/jobs/*",
          "arn:aws:logs:${var.aws_region}:*:log-group:/aws-glue/jobs/*:*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetTable",
          "glue:GetTables",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:DeleteTable",
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:BatchCreatePartition",
          "glue:BatchDeletePartition",
          "glue:BatchGetPartition"
        ]
        Resource = [
          "arn:aws:glue:${var.aws_region}:*:catalog",
          "arn:aws:glue:${var.aws_region}:*:database/*",
          "arn:aws:glue:${var.aws_region}:*:table/*/*"
        ]
      }
    ]
  })
}

# CloudWatch Log Group
resource "aws_cloudwatch_log_group" "glue_logs" {
  name              = "/aws-glue/jobs/nyc-taxi-etl-job"
  retention_in_days = 30
}

# Glue Job
resource "aws_glue_job" "nyc_taxi_etl" {
  name              = "nyc-taxi-etl-job"
  role_arn          = aws_iam_role.glue_role.arn
  max_retries       = 2
  timeout           = 2880 # 48 hours
  worker_type       = "G.1X"
  number_of_workers = 10

  command {
    script_location = "s3://${aws_s3_bucket.data_bucket.bucket}/scripts/nyc_taxi_etl.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--additional-python-modules"        = "pyiceberg==0.5.0"
    "--conf"                             = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "--conf"                             = "spark.sql.catalog.glue_catalog=org.apache.iceberg.aws.glue.GlueCatalog"
    "--conf"                             = "spark.sql.catalog.glue_catalog.warehouse=s3://${aws_s3_bucket.data_bucket.bucket}/warehouse"
    "--conf"                             = "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog"
    "--conf"                             = "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
    "--conf"                             = "spark.sql.catalog.glue_catalog.s3.region=${var.aws_region}"
    "--conf"                             = "spark.sql.catalog.glue_catalog.s3.endpoint=https://s3.${var.aws_region}.amazonaws.com"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  glue_version = "4.0"

  tags = {
    Name = "nyc-taxi-etl-job"
  }
}

# CloudWatch Dashboard
resource "aws_cloudwatch_dashboard" "nyc_taxi_dashboard" {
  dashboard_name = "nyc-taxi-pipeline-dashboard"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6

        properties = {
          metrics = [
            ["AWS/Glue", "glue.driver.aggregate.bytesRead", "JobName", "nyc-taxi-etl-job"],
            [".", "glue.driver.aggregate.bytesWritten", ".", "."],
            [".", "glue.driver.aggregate.elapsedTime", ".", "."]
          ]
          period = 300
          stat   = "Average"
          region = var.aws_region
          title  = "Glue Job Metrics"
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6

        properties = {
          metrics = [
            ["AWS/S3", "NumberOfObjects", "BucketName", aws_s3_bucket.data_bucket.bucket],
            [".", "BucketSizeBytes", ".", "."]
          ]
          period = 300
          stat   = "Average"
          region = var.aws_region
          title  = "S3 Storage Metrics"
        }
      }
    ]
  })
}

# CloudWatch Alarms
resource "aws_cloudwatch_metric_alarm" "glue_job_failure" {
  alarm_name          = "nyc-taxi-glue-job-failure"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "1"
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "AWS/Glue"
  period              = "300"
  statistic           = "Sum"
  threshold           = "0"
  alarm_description   = "This metric monitors Glue job failures"

  dimensions = {
    JobName = aws_glue_job.nyc_taxi_etl.name
  }
}

# S3 Bucket for Glue scripts
resource "aws_s3_bucket" "scripts_bucket" {
  bucket = "${var.s3_bucket_name}-scripts"

  tags = {
    Name = "nyc-taxi-scripts-bucket"
  }
}

# S3 Bucket public access block for scripts
resource "aws_s3_bucket_public_access_block" "scripts_bucket_public_access" {
  bucket = aws_s3_bucket.scripts_bucket.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# S3 Bucket versioning for scripts
resource "aws_s3_bucket_versioning" "scripts_bucket_versioning" {
  bucket = aws_s3_bucket.scripts_bucket.id
  versioning_configuration {
    status = "Enabled"
  }
}

# S3 Bucket encryption for scripts
resource "aws_s3_bucket_server_side_encryption_configuration" "scripts_bucket_encryption" {
  bucket = aws_s3_bucket.scripts_bucket.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
} 
