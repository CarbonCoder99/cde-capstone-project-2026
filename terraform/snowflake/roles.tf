locals {
  roles = {
    CDEBITE_LOADER      = "Loads raw data into the RAW schema."
    CDEBITE_TRANSFORMER = "Runs dbt: reads RAW, builds STAGING, INTERMEDIATE and MARTS."
    CDEBITE_ANALYST     = "Read-only access to MARTS."
  }

  # Privileges on the schemas themselves
  schema_grants = {
    loader_raw = {
      role       = "CDEBITE_LOADER"
      schema     = "RAW"
      privileges = ["USAGE", "CREATE TABLE", "CREATE STAGE", "CREATE FILE FORMAT"]
    }
    transformer_raw = {
      role       = "CDEBITE_TRANSFORMER"
      schema     = "RAW"
      privileges = ["USAGE"]
    }
    transformer_staging = {
      role       = "CDEBITE_TRANSFORMER"
      schema     = "STAGING"
      privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW"]
    }
    transformer_intermediate = {
      role       = "CDEBITE_TRANSFORMER"
      schema     = "INTERMEDIATE"
      privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW"]
    }
    transformer_marts = {
      role       = "CDEBITE_TRANSFORMER"
      schema     = "MARTS"
      privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW"]
    }
    analyst_marts = {
      role       = "CDEBITE_ANALYST"
      schema     = "MARTS"
      privileges = ["USAGE"]
    }
  }

  # Privileges on objects that will be created LATER (by the loader and dbt)
  future_grants = {
    transformer_raw_tables = {
      role               = "CDEBITE_TRANSFORMER"
      schema             = "RAW"
      object_type_plural = "TABLES"
      privileges         = ["SELECT"]
    }
    analyst_marts_tables = {
      role               = "CDEBITE_ANALYST"
      schema             = "MARTS"
      object_type_plural = "TABLES"
      privileges         = ["SELECT"]
    }
    analyst_marts_views = {
      role               = "CDEBITE_ANALYST"
      schema             = "MARTS"
      object_type_plural = "VIEWS"
      privileges         = ["SELECT"]
    }
  }
}

resource "snowflake_account_role" "functional" {
  for_each = local.roles

  name    = each.key
  comment = each.value
}

# Snowflake best practice: custom roles roll up to SYSADMIN
resource "snowflake_grant_account_role" "to_sysadmin" {
  for_each = snowflake_account_role.functional

  role_name        = each.value.name
  parent_role_name = "SYSADMIN"
}

resource "snowflake_grant_privileges_to_account_role" "warehouse_usage" {
  for_each = snowflake_account_role.functional

  account_role_name = each.value.name
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.main.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "database_usage" {
  for_each = snowflake_account_role.functional

  account_role_name = each.value.name
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.main.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "schema" {
  for_each = local.schema_grants

  account_role_name = snowflake_account_role.functional[each.value.role].name
  privileges        = each.value.privileges

  on_schema {
    schema_name = snowflake_schema.layers[each.value.schema].fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "future" {
  for_each = local.future_grants

  account_role_name = snowflake_account_role.functional[each.value.role].name
  privileges        = each.value.privileges

  on_schema_object {
    future {
      object_type_plural = each.value.object_type_plural
      in_schema          = snowflake_schema.layers[each.value.schema].fully_qualified_name
    }
  }
}