# Variante NFL: Pittsburgh Steelers (rama `feat/nfl-steelers`)

Esta rama adapta el lago de datos de API-Football (soccer) a **API-Sports American Football** para seguir a los **Pittsburgh Steelers** en la temporada NFL en curso. La arquitectura es la misma: Scheduler → Lambda → S3 raw → Glue → S3 curated → Athena, más DynamoDB.

## Qué cambia respecto a la versión de soccer

| Pieza | Soccer (`main`) | NFL (esta rama) |
|---|---|---|
| API | `v3.football.api-sports.io` | `v1.american-football.api-sports.io` (misma API key, pero hay que **activar American Football** en el dashboard) |
| Liga / temporada | Premier League (39), 2024 | NFL (1), **2026**. Si el plan no incluye 2026, la Lambda baja a 2025, 2024… y usa la más reciente disponible |
| Endpoints | fixtures, teams, standings | games, teams, standings |
| Tablas Athena | fixtures, teams, standings | games (marcador por cuarto y tiempo extra), teams, standings (conferencia, división, G-P-E) |
| Consultas | Victorias de local, goles por mes, conciliación de puntos | **01** bitácora de partidos de los Steelers · **02** puntos por mes de la liga frente a los Steelers · **03** tabla oficial frente al récord G-P-E calculado |
| Nombre de recursos | `e2-eq01-api-sports-*` | `e2-eq01-nfl-*` (puede convivir con la versión de soccer) |

**Región:** `us-east-2`. La cuenta del curso tiene una SCP que niega S3, DynamoDB, Glue y SQS en `us-east-1`.

Variables nuevas en `terraform.tfvars`: `season` (2026), `season_fallback_years` (3), `focus_team` ("Pittsburgh Steelers") y `api_base_url`.

## Probarlo en AWS CloudShell

```bash
git clone -b feat/nfl-steelers https://github.com/miguelphellps2019-tech/E2_EQ01.git E2_EQ01_nfl
cd E2_EQ01_nfl
bash scripts/cloudshell_setup.sh && source ~/.bashrc
./scripts/deploy.sh                  # pega la API key (no se muestra) y escribe "yes"
./scripts/trigger_pipeline.sh        # la respuesta indica "season" y "seasons_skipped"
python3 scripts/run_athena_queries.py
cat evidencias/athena-query-metrics.md evidencias/01_team_game_log-results.csv
```

Al terminar, borra todo:

```bash
./scripts/destroy.sh
```

> CloudShell tiene solo 1 GB en el home. `deploy.sh` y `destroy.sh` guardan los proveedores de Terraform en `/tmp`; si ves `no space left on device`, libera espacio con `rm -rf ~/.cache/pip` y borra carpetas `.terraform` viejas.

## Notas

- La Lambda prueba primero `games` para la temporada pedida. Cada temporada que el plan rechaza cuesta **1** solicitud; un error de cuota diaria no dispara más intentos.
- `run_athena_queries.py` usa la temporada que realmente cargó la Lambda (`evidencias/lambda-manual-response.json`). Las consultas con nombre de Athena usan `var.season`.
- El esquema de la API se lee de forma tolerante: si un campo no existe, Glue lo deja en NULL en lugar de fallar. Tras la primera corrida real, revisa el JSON de `raw/` si alguna columna sale vacía.
- Los datos de `tests/sample_api/` son **marcadores inventados** para la simulación, no resultados reales.
