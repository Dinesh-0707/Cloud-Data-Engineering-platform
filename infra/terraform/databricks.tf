locals {
  uc_role_name = "${var.project}-${var.env}-uc-access"
  uc_role_arn  = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.uc_role_name}"
  layers       = ["bronze", "silver", "gold", "ops", "staging"]
}

# ---- Unity Catalog storage credential -> IAM role -> S3 -----------------------------
# The credential is created first with the role ARN it *will* have; its external ID then
# goes into the role's trust policy (the documented pattern that breaks the cycle).
resource "databricks_storage_credential" "lake" {
  name = "${var.project}-${var.env}-lake"
  aws_iam_role {
    role_arn = local.uc_role_arn
  }
  comment = "Access to the ${var.project} lake bucket"
}

data "databricks_aws_unity_catalog_assume_role_policy" "lake" {
  aws_account_id = data.aws_caller_identity.current.account_id
  role_name      = local.uc_role_name
  external_id    = databricks_storage_credential.lake.aws_iam_role[0].external_id
}

data "databricks_aws_unity_catalog_policy" "lake" {
  aws_account_id = data.aws_caller_identity.current.account_id
  bucket_name    = aws_s3_bucket.lake.id
  role_name      = local.uc_role_name
}

resource "aws_iam_role" "uc_access" {
  name               = local.uc_role_name
  assume_role_policy = data.databricks_aws_unity_catalog_assume_role_policy.lake.json
}

resource "aws_iam_role_policy" "uc_access" {
  name   = "lake-access"
  role   = aws_iam_role.uc_access.id
  policy = data.databricks_aws_unity_catalog_policy.lake.json
}

# IAM is eventually consistent; give the role time before UC validates it.
resource "time_sleep" "iam_propagation" {
  depends_on      = [aws_iam_role_policy.uc_access]
  create_duration = "20s"
}

resource "databricks_external_location" "lake" {
  name            = "${var.project}-${var.env}-lake"
  url             = "s3://${aws_s3_bucket.lake.id}/"
  credential_name = databricks_storage_credential.lake.name
  comment         = "Raw zone, checkpoints and managed tables"
  depends_on      = [time_sleep.iam_propagation]
}

# ---- Catalog and medallion schemas --------------------------------------------------
resource "databricks_catalog" "mobility" {
  name         = var.catalog_name
  storage_root = "s3://${aws_s3_bucket.lake.id}/managed"
  comment      = "NYC mobility lakehouse"
  properties   = { project = var.project }
  depends_on   = [databricks_external_location.lake]
}

resource "databricks_schema" "layer" {
  for_each     = toset(local.layers)
  catalog_name = databricks_catalog.mobility.name
  name         = each.value
}

# Power BI users read gold only.
resource "databricks_grants" "gold" {
  schema = "${databricks_catalog.mobility.name}.${databricks_schema.layer["gold"].name}"
  grant {
    principal  = var.powerbi_group
    privileges = ["USE_SCHEMA", "SELECT"]
  }
}

resource "databricks_grants" "catalog" {
  catalog = databricks_catalog.mobility.name
  grant {
    principal  = var.powerbi_group
    privileges = ["USE_CATALOG"]
  }
}

# ---- Compute -----------------------------------------------------------------------
# Serverless SQL warehouse for dbt and Power BI: starts in seconds, stops after 10 idle
# minutes, so it costs nothing overnight.
resource "databricks_sql_endpoint" "bi" {
  name                      = "${var.project}-${var.env}-bi"
  cluster_size              = "2X-Small"
  min_num_clusters          = 1
  max_num_clusters          = 2
  auto_stop_mins            = 10
  enable_serverless_compute = true
  warehouse_type            = "PRO"
  tags {
    custom_tags {
      key   = "project"
      value = var.project
    }
  }
}

# Guardrails for job clusters: bounded size, spot, mandatory cost tag.
resource "databricks_cluster_policy" "etl" {
  name       = "${var.project}-${var.env}-etl"
  definition = jsonencode(local.etl_policy)
}

locals {
  etl_policy = {
    "autoscale.max_workers"       = { type = "range", maxValue = 8, defaultValue = 4 }
    "node_type_id"                = { type = "allowlist", values = ["m6gd.large", "m6gd.xlarge", "m6gd.2xlarge"] }
    "aws_attributes.availability" = { type = "fixed", value = "SPOT_WITH_FALLBACK" }
    "custom_tags.project"         = { type = "fixed", value = var.project }
  }
}
