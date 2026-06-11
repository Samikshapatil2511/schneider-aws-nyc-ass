output "s3_data_bucket_name" {
  description = "Name of the S3 bucket for data storage"
  value       = aws_s3_bucket.data_bucket.bucket
}

output "s3_data_bucket_arn" {
  description = "ARN of the S3 bucket for data storage"
  value       = aws_s3_bucket.data_bucket.arn
}

output "s3_scripts_bucket_name" {
  description = "Name of the S3 bucket for Glue scripts"
  value       = aws_s3_bucket.scripts_bucket.bucket
}

output "glue_job_name" {
  description = "Name of the Glue ETL job"
  value       = aws_glue_job.nyc_taxi_etl.name
}

output "glue_job_arn" {
  description = "ARN of the Glue ETL job"
  value       = aws_glue_job.nyc_taxi_etl.arn
}

output "glue_role_arn" {
  description = "ARN of the IAM role for Glue"
  value       = aws_iam_role.glue_role.arn
}

output "cloudwatch_log_group_name" {
  description = "Name of the CloudWatch log group"
  value       = aws_cloudwatch_log_group.glue_logs.name
}

output "cloudwatch_dashboard_name" {
  description = "Name of the CloudWatch dashboard"
  value       = aws_cloudwatch_dashboard.nyc_taxi_dashboard.dashboard_name
}

output "cloudwatch_dashboard_url" {
  description = "URL of the CloudWatch dashboard"
  value       = "https://${var.aws_region}.console.aws.amazon.com/cloudwatch/home?region=${var.aws_region}#dashboards:name=${aws_cloudwatch_dashboard.nyc_taxi_dashboard.dashboard_name}"
}

output "glue_console_url" {
  description = "URL to the Glue console for the job"
  value       = "https://${var.aws_region}.console.aws.amazon.com/glue/home?region=${var.aws_region}#/etl/jobs/details/${aws_glue_job.nyc_taxi_etl.name}"
}

output "s3_console_url" {
  description = "URL to the S3 console for the data bucket"
  value       = "https://s3.console.aws.amazon.com/s3/buckets/${aws_s3_bucket.data_bucket.bucket}"
}

output "deployment_summary" {
  description = "Summary of deployed resources"
  value = {
    region               = var.aws_region
    environment          = var.environment
    data_bucket          = aws_s3_bucket.data_bucket.bucket
    scripts_bucket       = aws_s3_bucket.scripts_bucket.bucket
    glue_job             = aws_glue_job.nyc_taxi_etl.name
    worker_type          = aws_glue_job.nyc_taxi_etl.worker_type
    number_of_workers    = aws_glue_job.nyc_taxi_etl.number_of_workers
    timeout_minutes      = aws_glue_job.nyc_taxi_etl.timeout
    max_retries          = aws_glue_job.nyc_taxi_etl.max_retries
    cloudwatch_log_group = aws_cloudwatch_log_group.glue_logs.name
    cloudwatch_dashboard = aws_cloudwatch_dashboard.nyc_taxi_dashboard.dashboard_name
  }
} 
