# Variante NFL: Pittsburgh Steelers, temporada 2024 (rama `feat/nfl-steelers`)

Esta rama adapta el lago de datos de API-Football (soccer) a **API-Sports American Football** para seguir a los **Pittsburgh Steelers** en la **temporada NFL 2024** (septiembre de 2024 a febrero de 2025). La arquitectura es la misma: Scheduler → Lambda → S3 raw → Glue → S3 curated → Athena, más DynamoDB.

## Por qué 2024

El plan gratuito de API-Sports solo da acceso a las temporadas **2022 a 2024**. Si se pide otra, la API responde `"Free plans do not have access to this season, try from 2022 to 2024."`. Por eso:

- `season = 2024` es el valor por defecto, y Terraform rechaza cualquier valor fuera de 2022–2024.
- La Lambda pide una sola temporada. Si el plan la rechazara, falla tras **una** solicitud con un mensaje claro y marca la corrida como `FAILED` en DynamoDB.

## Qué cambia respecto a la versión de soccer

| Pieza | Soccer (`main`) | NFL (esta rama) |
|---|---|---|
| API | `v3.football.api-sports.io` | `v1.american-football.api-sports.io`. Es la misma API key, pero hay que **activar American Football** en el dashboard |
| Liga y temporada | Premier League (39), 2024 | NFL (1), 2024 |
| Endpoints | fixtures, teams, standings | games, teams, standings |
| Tablas Athena | fixtures, teams, standings | games (marcador por cuarto y tiempo extra), teams, standings (conferencia, división, G-P-E) |
| Consultas | Victorias de local, goles por mes, conciliación de puntos | **01** bitácora de partidos de los Steelers · **02** puntos por mes de la liga frente a los Steelers · **03** tabla oficial frente al récord G-P-E calculado |
| Nombre de recursos | `e2-eq01-api-sports-*` | `e2-eq01-nfl-*`, que puede convivir con la versión de soccer |

## Permisos y región (cuenta del curso)

- **Región `us-east-2`.** Una SCP del curso niega S3, DynamoDB, Glue y SQS en `us-east-1`. `us-east-2` es el valor por defecto, y Terraform rechaza `us-east-1` con una explicación.
- **API key por variable de entorno cifrada** (`TF_VAR_api_key`). La SCP bloquea `ssm:PutParameter`, así que no se usa SSM. `deploy.sh` pide la clave sin mostrarla, y nunca se guarda en el repo.
- **Rol de Glue con acceso a todo el bucket del proyecto.** El bucket es exclusivo de este proyecto. Spark escribe marcadores (`curated_$folder$`, `_temporary/`) fuera de `curated/*`, y el job borra la temporada anterior antes de reescribirla. Con permisos por prefijo, eso fallaba.

## Cómo funciona el job de Glue

- El aplanado del JSON es **Python puro** (`flatten_games`, `flatten_teams` y `flatten_standings` en `src/glue/raw_to_curated.py`), y se prueba localmente sin Spark.
- `SCHEMAS` define columnas y tipos de forma explícita. Una prueba exige que coincidan con `catalog.tf`.
- Spark solo crea el DataFrame con ese esquema y escribe Parquet particionado. No infiere esquemas.
- Si algo falla, el job imprime el traceback completo, y `trigger_pipeline.sh` muestra el `ErrorMessage` de Glue y las líneas de error del log.
- Sin reintento automático (`max_retries = 0`) y con un timeout de 10 minutos.

## Resultados reales (corrida en AWS)

El pipeline completo se ejecutó en `us-east-2`: Lambda (335 partidos, 34 equipos, 32 posiciones), Glue `SUCCEEDED` y 3 de 3 consultas de Athena en `SUCCEEDED`, con 9–13 KB escaneados por consulta.

- La página [`docs/resultados_nfl_2024.html`](resultados_nfl_2024.html) muestra el récord 10-7, la eliminación 14-28 en Wild Card, la diferencia de puntos por partido y la bitácora.
- La presentación completa del proyecto está en [`docs/presentacion_nfl.html`](presentacion_nfl.html): la corrida real paso a paso, la arquitectura, el pipeline y la estructura del repositorio.
- Los archivos originales de Athena están en `evidencias/nfl_2024/`.

## Probarlo en AWS CloudShell

**Primera vez:**

```bash
git clone -b feat/nfl-steelers https://github.com/miguelphellps2019-tech/E2_EQ01.git E2_EQ01_nfl
cd E2_EQ01_nfl
bash scripts/cloudshell_setup.sh && source ~/.bashrc
./scripts/deploy.sh                  # pega la API key (no se muestra) y escribe "yes"
./scripts/trigger_pipeline.sh        # Lambda → S3 → DynamoDB → Glue; espera a que Glue termine
python3 scripts/run_athena_queries.py
cat evidencias/athena-query-metrics.md evidencias/01_team_game_log-results.csv
```

**Si ya lo tenías desplegado**, actualiza sin destruir:

```bash
cd E2_EQ01_nfl && git pull
./scripts/deploy.sh                  # actualiza IAM, Lambda, el job y el script de Glue
./scripts/trigger_pipeline.sh
python3 scripts/run_athena_queries.py
```

> `trigger_pipeline.sh` no sube el script de Glue. Siempre corre `deploy.sh` después de un `git pull`.

Al terminar, borra todo:

```bash
./scripts/destroy.sh
```

> CloudShell tiene solo 1 GB en el home. `deploy.sh` y `destroy.sh` guardan los proveedores de Terraform en `/tmp`. Si ves `no space left on device`, libera espacio con `rm -rf ~/.cache/pip` y borra carpetas `.terraform` viejas.

## Si Glue falla

`trigger_pipeline.sh` imprime el mensaje de error y las últimas líneas del log `/aws-glue/jobs/e2-eq01-nfl/error`. Copia esa salida completa. No contiene tu API key.

## Notas

- Cada corrida descarga la temporada completa: 3 solicitudes de las 100 diarias del plan gratuito.
- Las consultas de Athena (`run_athena_queries.py` y las consultas con nombre) usan `var.season`: 2024, con meses de `2024-08` a `2025-03`.
- Los datos de `tests/sample_api/` son **marcadores inventados** para las pruebas, no resultados reales.
- Pruebas locales: `pytest -q`. Cubren la Lambda con AWS simulado (moto), la transformación de Glue y el contrato de esquema con el catálogo.
