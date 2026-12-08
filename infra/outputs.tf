output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "warehouse_uri" {
  value = "s3://${aws_s3_bucket.lake.bucket}/warehouse"
}

output "emr_serverless_application_id" {
  value = aws_emrserverless_application.spark.id
}

output "spark_job_role_arn" {
  value = aws_iam_role.spark_job.arn
}

output "athena_workgroup" {
  value = aws_athena_workgroup.analytics.name
}
