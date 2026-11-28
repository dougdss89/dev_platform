# Read access to the landing volume received from dev through Delta Sharing (prd only).
# The shared catalog itself is created from the share outside Terraform
# (CREATE CATALOG <name> USING SHARE <provider>.<share>) and is read-only, so only the
# service principal's grants are managed here. The volume keeps the same 3-level
# name as dev (<catalog>.raw.landing_data), so the pipeline code works unchanged.
resource "databricks_grant" "shared_landing_catalog_use" {
  count      = var.grant_shared_landing ? 1 : 0
  catalog    = var.shared_landing_catalog
  principal  = var.sp_application_id
  privileges = ["USE_CATALOG"]
}

resource "databricks_grant" "shared_landing_schema_use" {
  count      = var.grant_shared_landing ? 1 : 0
  schema     = "${var.shared_landing_catalog}.${local.landing[1]}"
  principal  = var.sp_application_id
  privileges = ["USE_SCHEMA"]
}

resource "databricks_grant" "shared_landing_read" {
  count      = var.grant_shared_landing ? 1 : 0
  volume     = "${var.shared_landing_catalog}.${local.landing[1]}.${local.landing[2]}"
  principal  = var.sp_application_id
  privileges = ["READ_VOLUME"]
}
