locals {
  warehouse_name = "CDEBITE_WH"
  database_name  = "CDEBITE"

  # One schema per pipeline layer
  schemas = {
    RAW          = "Landing zone: data loaded as-is from S3 with load metadata."
    STAGING      = "Cleaned and standardised views of raw data (dbt staging models)."
    INTERMEDIATE = "Joined and enriched building blocks (dbt intermediate models)."
    MARTS        = "Dimensional models for analytics (facts and dimensions)."
  }
}

resource "snowflake_warehouse" "main" {
  name                = local.warehouse_name
  warehouse_size      = "XSMALL"
  auto_suspend        = 60
  auto_resume         = "true"
  initially_suspended = true
  comment             = "Compute for CDEBite loading and dbt transformations."
}

resource "snowflake_database" "main" {
  name    = local.database_name
  comment = "CDEBite unified analytics platform."
}

resource "snowflake_schema" "layers" {
  for_each = local.schemas

  database = snowflake_database.main.name
  name     = each.key
  comment  = each.value
}