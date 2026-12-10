# Evidencia de consultas Athena

Generado: `2026-12-10T01:11:29.708052+00:00`  
Región: `us-east-2` · Base: `e2_eq01_nfl_analytics` · Workgroup: `e2-eq01-nfl-wg`  
Liga: `1` · Temporada: `2024` · Equipo: `Pittsburgh Steelers`

| Consulta | Estado | Bytes escaneados | MiB | Tiempo total (ms) | Costo estimado USD* | Execution ID |
|---|---:|---:|---:|---:|---:|---|
| 01_team_game_log.sql | SUCCEEDED | 13,093 | 0.012 | 57,523 | 0.000050 | `ab40f27a-3c9a-4c41-80ab-392266af1571` |
| 02_points_by_month.sql | SUCCEEDED | 10,779 | 0.010 | 60,069 | 0.000050 | `b965d0e2-66fd-4e2c-92fb-53eb4d606549` |
| 03_reconcile_standings.sql | SUCCEEDED | 9,483 | 0.009 | 112,906 | 0.000050 | `7b168c6d-8dac-4aa3-8193-cceee5c999ec` |

*Estimación a USD 5/TB y mínimo facturable de 10 MB por consulta. El criterio de entrega usa el valor exacto `DataScannedInBytes` mostrado en la tabla.*
