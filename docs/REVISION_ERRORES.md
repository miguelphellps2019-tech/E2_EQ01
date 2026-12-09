# Revisión de errores: E2_EQ01

**Fecha:** 9 de diciembre de 2026
**Rama:** `fix/revision-y-presentacion`
**Método:** revisión del código completo, `terraform fmt`/`validate` (Terraform 1.9.8 y AWS provider 6.75.0), `pytest` y una simulación local del pipeline con moto (véase [SIMULACION_LOCAL.md](../evidencias/SIMULACION_LOCAL.md)).

Leyenda de estado:
- **Confirmado:** reproducido con una herramienta o prueba.
- **Por análisis:** se deduce de la documentación de AWS o del código, pero solo se puede comprobar al 100 % desplegando.

## Corregidos

| # | Severidad | Estado | Dónde | Problema | Corrección |
|---|---|---|---|---|---|
| 1 | **Alta (seguridad)** | Por análisis | `infrastructure/terraform/access_roles.tf:56` | El rol `data-engineer` tenía `lambda:GetFunction`. Esa acción devuelve las variables de entorno de Lambda en texto plano, incluida `API_KEY` cuando se despliega con `TF_VAR_api_key` (el método que usa la cuenta del curso). Eso contradice el diseño ("no lee la clave"). | Se quitó `lambda:GetFunction`. Se documentó que tampoco debe darse `GetFunctionConfiguration`. |
| 2 | Media | Por análisis | `compute.tf:97` | `--custom-logGroup-prefix` y `--custom-logStream-prefix` solo aplican con *continuous logging*. Sin `--enable-continuous-cloudwatch-log`, los log groups `glue_error`/`glue_output` que crea Terraform (y que `collect_evidence.sh` reporta) quedaban vacíos. | Se agregó `"--enable-continuous-cloudwatch-log" = "true"`. |
| 3 | Media | **Confirmado** (test) | `compute.tf:26`, `app.py:410` | `timeout = 120`, pero el peor caso de reintentos es 3 endpoints × 3 intentos × 25 s + backoff ≈ 230 s. Lambda moría por timeout sin registrar nada. | Se subió el timeout a 300 s. `_get_json` deja de reintentar si no queda tiempo (`context.get_remaining_time_in_millis()`). Test: `test_retries_stop_when_lambda_is_out_of_time`. |
| 4 | Media | **Confirmado** (test) | `app.py:344`, `iam.tf:51`, `trigger_pipeline.sh` | Con `max_concurrent_runs = 1`, un reintento o una segunda invocación el mismo día mientras Glue corre lanzaba `ConcurrentRunsExceededException` después de escribir raw, y la Lambda terminaba en error. | Se captura la excepción, la corrida queda `GLUE_ALREADY_RUNNING` y se devuelve el JobRunId en curso (`glue:GetJobRuns` añadido al rol). Test: `test_second_invocation_while_glue_running_does_not_fail`. |
| 5 | Media | Por análisis | `compute.tf:58` | Reintentos duplicados: EventBridge Scheduler reintenta 3 veces y, encima, Lambda asíncrona reintenta 2 más por cada entrega. Un fallo persistente generaba hasta 12 ejecuciones y 36 llamadas al API (cuota: 100/día). | `aws_lambda_function_event_invoke_config` con `maximum_retry_attempts = 0`. Scheduler y la DLQ quedan como el único mecanismo. |
| 6 | Media | **Confirmado** (test) | `app.py:382` | Si algo fallaba (API, S3, DynamoDB o Glue), la corrida nunca quedaba marcada en DynamoDB y no había rastro operacional. | `try/except` en el handler. `_mark_run_failed` guarda `FAILED`, `error_message` y `failed_at` sin ocultar la excepción original. Test: `test_api_logical_error_marks_run_failed_and_writes_nothing`. |
| 7 | Baja | **Confirmado** (`fmt -check` salía con código 3) | `athena.tf`, `catalog.tf`, `compute.tf`, `versions.tf` | El formato HCL estaba desalineado, así que `make validate` fallaba. | `terraform fmt -recursive`. |
| 8 | Baja | Por análisis | `storage.tf:232` | El bucket tiene versionado y las reglas `expiration` dejan *delete markers* que nunca se limpiaban. | Nueva regla con `expired_object_delete_marker = true`. |
| 9 | Baja | Por análisis | `raw_to_curated.py:96` | Con `partitionOverwriteMode=dynamic`, si un partido se reprograma a otro mes, su copia vieja quedaba en la partición anterior y Athena lo contaba dos veces. | `purge_league_seasons` borra `curated/fixtures/league_id=X/season=Y/` antes de reescribir. Es seguro porque cada corrida trae la temporada completa y el raw se conserva. |
| 10 | Docs | Confirmado | `README.md`, `docs/architecture.md`, `docs/adr/ADR-001…`, `docs/data_structure.md`, `iam/README.md`, `evidencias/VALIDACION_LOCAL.md` | Contradicciones: "No pase la clave como variable Terraform" frente a un inicio rápido que la pasa así; "Lambda lee de SSM"; timeout de 120 s; "6 pruebas". | Textos unificados. |

## Pendientes o a tener en cuenta (sin cambio)

- **API key en el estado de Terraform.** Con `TF_VAR_api_key`, la clave queda en `terraform.tfstate` y en la configuración de Lambda. Es inevitable si la SCP bloquea SSM. Lo mitigan los puntos 1 y 10 y la advertencia del README. No compartan el `.tfstate`.
- **Avisos de deprecación del provider 6.75.** `hash_key`/`range_key` en `aws_dynamodb_table` están deprecados en favor de `key_schema`. Funcionan; no se migraron para no romper versiones 6.x anteriores.
- **Glue no se puede ejecutar localmente** (requiere Java/Spark y el runtime de Glue). Se cubre con `tests/test_schema_contract.py`, que compara las columnas que escribe Glue con las del Catalog. La ejecución real se valida con `trigger_pipeline.sh` en AWS.
- **`DynamoDB status`** queda en `GLUE_STARTED`. La Lambda no espera a Glue, así que el estado final del job se consulta en Glue (`get-job-run`), no en DynamoDB.
- **Plan gratuito de API-Football:** cubre temporadas históricas (2022–2024). Confirmen en su *dashboard* que `season = 2024` sigue disponible.
