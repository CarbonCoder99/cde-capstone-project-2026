output "snowflake_account_identifier" {
  value = "${var.snowflake_organization_name}-${var.snowflake_account_name}"
}

output "warehouse_name" {
  value = snowflake_warehouse.main.name
}

output "database_name" {
  value = snowflake_database.main.name
}

output "airflow_user" {
  value = snowflake_service_user.airflow.name
}