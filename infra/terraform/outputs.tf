output "lake_root" {
  description = "Set as LAKE_ROOT for Airflow and the bundle variable lake_root"
  value       = "s3://${aws_s3_bucket.lake.id}"
}

output "ingestion_policy_arn" {
  value = aws_iam_policy.ingestion_writer.arn
}

output "sql_warehouse_http_path" {
  description = "DATABRICKS_HTTP_PATH for dbt, and the Power BI connection"
  value       = databricks_sql_endpoint.bi.odbc_params[0].path
}

output "cluster_policy_id" {
  value = databricks_cluster_policy.etl.id
}
