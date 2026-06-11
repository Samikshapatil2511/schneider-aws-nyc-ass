variable "aws_region" {
  description = "AWS region for deployment"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be one of: dev, staging, prod."
  }
}

variable "s3_bucket_name" {
  description = "Name of the S3 bucket for data storage"
  type        = string
  default     = "nyc-taxi-data-pipeline"

  validation {
    condition     = length(var.s3_bucket_name) >= 3 && length(var.s3_bucket_name) <= 63
    error_message = "S3 bucket name must be between 3 and 63 characters."
  }
}

variable "glue_job_name" {
  description = "Name of the Glue ETL job"
  type        = string
  default     = "nyc-taxi-etl-job"
}

variable "glue_worker_type" {
  description = "AWS Glue worker type"
  type        = string
  default     = "G.1X"

  validation {
    condition     = contains(["Standard", "G.1X", "G.2X"], var.glue_worker_type)
    error_message = "Worker type must be one of: Standard, G.1X, G.2X."
  }
}

variable "glue_number_of_workers" {
  description = "Number of Glue workers"
  type        = number
  default     = 10

  validation {
    condition     = var.glue_number_of_workers >= 1 && var.glue_number_of_workers <= 100
    error_message = "Number of workers must be between 1 and 100."
  }
}

variable "glue_timeout" {
  description = "Glue job timeout in minutes"
  type        = number
  default     = 2880 # 48 hours

  validation {
    condition     = var.glue_timeout >= 1 && var.glue_timeout <= 2880
    error_message = "Timeout must be between 1 and 2880 minutes."
  }
}

variable "glue_max_retries" {
  description = "Maximum number of Glue job retries"
  type        = number
  default     = 2

  validation {
    condition     = var.glue_max_retries >= 0 && var.glue_max_retries <= 10
    error_message = "Max retries must be between 0 and 10."
  }
}

variable "cloudwatch_log_retention" {
  description = "CloudWatch log retention in days"
  type        = number
  default     = 30

  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1827, 3653], var.cloudwatch_log_retention)
    error_message = "Log retention must be one of the allowed values."
  }
}

variable "data_retention_days" {
  description = "Data retention period in days"
  type        = number
  default     = 2555 # 7 years

  validation {
    condition     = var.data_retention_days >= 1
    error_message = "Data retention must be at least 1 day."
  }
}

variable "tags" {
  description = "Additional tags for resources"
  type        = map(string)
  default     = {}
} 
