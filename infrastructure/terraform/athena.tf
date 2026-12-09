resource "aws_athena_workgroup" "analytics" {
  name          = local.workgroup_name
  description   = "Controlled Athena workgroup for ${var.project_name}"
  state         = "ENABLED"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.data_lake.id}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

locals {
  named_queries = {
    "01-team-game-log"       = { file = "01_team_game_log.sql", description = "Game log of the focus team (${var.focus_team})" }
    "02-points-by-month"     = { file = "02_points_by_month.sql", description = "League vs focus-team points by month" }
    "03-reconcile-standings" = { file = "03_reconcile_standings.sql", description = "Official standings vs W-L-T calculated from games" }
  }
}

resource "aws_athena_named_query" "steelers" {
  for_each = local.named_queries

  name        = each.key
  description = each.value.description
  database    = aws_glue_catalog_database.analytics.name
  workgroup   = aws_athena_workgroup.analytics.id
  query = replace(replace(replace(replace(replace(
    file("${path.module}/../../athena/queries/${each.value.file}"),
    "{{DATABASE}}", aws_glue_catalog_database.analytics.name),
    "{{LEAGUE_ID}}", tostring(var.league_id)),
    "{{NEXT_SEASON}}", tostring(var.season + 1)),
    "{{SEASON}}", tostring(var.season)),
  "{{TEAM}}", replace(var.focus_team, "'", "''"))
}
