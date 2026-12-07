output "bucket_lake" { value = aws_s3_bucket.lake.bucket }
output "bucket_code" { value = aws_s3_bucket.code.bucket }
output "state_machine_arn" { value = aws_sfn_state_machine.pipeline.arn }
output "glue_jobs" { value = { for k, j in aws_glue_job.pipeline : k => j.name } }
