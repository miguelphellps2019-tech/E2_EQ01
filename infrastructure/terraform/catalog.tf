locals {
  games_columns = [
    { name = "game_id", type = "bigint" },
    { name = "stage", type = "string" },
    { name = "week", type = "string" },
    { name = "kickoff", type = "timestamp" },
    { name = "venue_name", type = "string" },
    { name = "venue_city", type = "string" },
    { name = "status_short", type = "string" },
    { name = "status_long", type = "string" },
    { name = "league_name", type = "string" },
    { name = "home_team_id", type = "bigint" },
    { name = "home_team_name", type = "string" },
    { name = "away_team_id", type = "bigint" },
    { name = "away_team_name", type = "string" },
    { name = "home_q1", type = "int" },
    { name = "home_q2", type = "int" },
    { name = "home_q3", type = "int" },
    { name = "home_q4", type = "int" },
    { name = "home_overtime", type = "int" },
    { name = "home_points", type = "int" },
    { name = "away_q1", type = "int" },
    { name = "away_q2", type = "int" },
    { name = "away_q3", type = "int" },
    { name = "away_q4", type = "int" },
    { name = "away_overtime", type = "int" },
    { name = "away_points", type = "int" },
    { name = "run_id", type = "string" },
    { name = "ingested_at", type = "timestamp" },
    { name = "source_file", type = "string" }
  ]

  teams_columns = [
    { name = "team_id", type = "bigint" },
    { name = "team_name", type = "string" },
    { name = "team_code", type = "string" },
    { name = "city", type = "string" },
    { name = "coach", type = "string" },
    { name = "owner", type = "string" },
    { name = "stadium", type = "string" },
    { name = "established_year", type = "int" },
    { name = "logo_url", type = "string" },
    { name = "run_id", type = "string" },
    { name = "ingested_at", type = "timestamp" },
    { name = "source_file", type = "string" }
  ]

  standings_columns = [
    { name = "position", type = "int" },
    { name = "team_id", type = "bigint" },
    { name = "team_name", type = "string" },
    { name = "conference", type = "string" },
    { name = "division", type = "string" },
    { name = "won", type = "int" },
    { name = "lost", type = "int" },
    { name = "ties", type = "int" },
    { name = "points_for", type = "int" },
    { name = "points_against", type = "int" },
    { name = "points_difference", type = "int" },
    { name = "record_home", type = "string" },
    { name = "record_road", type = "string" },
    { name = "record_conference", type = "string" },
    { name = "record_division", type = "string" },
    { name = "streak", type = "string" },
    { name = "run_id", type = "string" },
    { name = "ingested_at", type = "timestamp" },
    { name = "source_file", type = "string" }
  ]
}

resource "aws_glue_catalog_database" "analytics" {
  name        = local.database_name
  description = "Curated API-Sports NFL data exposed to Amazon Athena"
}

resource "aws_glue_catalog_table" "games" {
  database_name = aws_glue_catalog_database.analytics.name
  name          = "games"
  description   = "Latest NFL game snapshot, stored as Parquet and partitioned by league, season, and month"
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                               = "TRUE"
    classification                         = "parquet"
    "parquet.compression"                  = "SNAPPY"
    "projection.enabled"                   = "true"
    "projection.league_id.type"            = "integer"
    "projection.league_id.range"           = "1,100000"
    "projection.season.type"               = "integer"
    "projection.season.range"              = "2010,2035"
    "projection.event_month.type"          = "date"
    "projection.event_month.range"         = "2010-01,2035-12"
    "projection.event_month.format"        = "yyyy-MM"
    "projection.event_month.interval"      = "1"
    "projection.event_month.interval.unit" = "MONTHS"
    "storage.location.template"            = "s3://${aws_s3_bucket.data_lake.id}/curated/games/league_id=$${league_id}/season=$${season}/event_month=$${event_month}/"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/curated/games/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "ParquetHiveSerDe"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = local.games_columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }

  partition_keys {
    name = "league_id"
    type = "int"
  }

  partition_keys {
    name = "season"
    type = "int"
  }

  partition_keys {
    name = "event_month"
    type = "string"
  }
}

resource "aws_glue_catalog_table" "teams" {
  database_name = aws_glue_catalog_database.analytics.name
  name          = "teams"
  description   = "NFL teams returned by API-Sports American Football"
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                     = "TRUE"
    classification               = "parquet"
    "parquet.compression"        = "SNAPPY"
    "projection.enabled"         = "true"
    "projection.league_id.type"  = "integer"
    "projection.league_id.range" = "1,100000"
    "projection.season.type"     = "integer"
    "projection.season.range"    = "2010,2035"
    "storage.location.template"  = "s3://${aws_s3_bucket.data_lake.id}/curated/teams/league_id=$${league_id}/season=$${season}/"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/curated/teams/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "ParquetHiveSerDe"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = local.teams_columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }

  partition_keys {
    name = "league_id"
    type = "int"
  }

  partition_keys {
    name = "season"
    type = "int"
  }
}

resource "aws_glue_catalog_table" "standings" {
  database_name = aws_glue_catalog_database.analytics.name
  name          = "standings"
  description   = "Latest NFL standings by team"
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                     = "TRUE"
    classification               = "parquet"
    "parquet.compression"        = "SNAPPY"
    "projection.enabled"         = "true"
    "projection.league_id.type"  = "integer"
    "projection.league_id.range" = "1,100000"
    "projection.season.type"     = "integer"
    "projection.season.range"    = "2010,2035"
    "storage.location.template"  = "s3://${aws_s3_bucket.data_lake.id}/curated/standings/league_id=$${league_id}/season=$${season}/"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/curated/standings/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      name                  = "ParquetHiveSerDe"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = local.standings_columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }

  partition_keys {
    name = "league_id"
    type = "int"
  }

  partition_keys {
    name = "season"
    type = "int"
  }
}
