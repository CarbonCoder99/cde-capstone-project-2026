resource "snowflake_service_user" "airflow" {
  name              = "SVC_AIRFLOW"
  comment           = "Service user for Airflow loads and dbt runs (key-pair auth only)."
  default_warehouse = snowflake_warehouse.main.name
  default_role      = "CDEBITE_LOADER"
  rsa_public_key    = var.airflow_rsa_public_key
}

# One user, two roles: the load task uses LOADER; dbt selects TRANSFORMER in its profile.
resource "snowflake_grant_account_role" "airflow" {
  for_each = toset(["CDEBITE_LOADER", "CDEBITE_TRANSFORMER"])

  role_name = snowflake_account_role.functional[each.key].name
  user_name = snowflake_service_user.airflow.name
}