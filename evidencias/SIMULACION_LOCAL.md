# Simulación local del pipeline (sin AWS ni API key)

**Fecha:** 9 de diciembre de 2026 · **Entorno:** Windows 11, Python 3.14, moto 5.2.7, boto3 1.44, Terraform 1.9.8, AWS provider 6.75.0

## Qué se simula

| Pieza real | En la simulación |
|---|---|
| API-Football (`/fixtures`, `/teams`, `/standings`) | Respuestas de ejemplo en `tests/sample_api/*.json`: 4 partidos, 4 equipos y la tabla de la Premier League 2024 (datos **inventados**, no oficiales). |
| S3, DynamoDB, Glue | `moto` (AWS simulado en memoria). |
| Lambda | Se ejecuta `src/lambda_ingest/app.py` real (`lambda_handler`). |
| Glue Spark | No se ejecuta (requiere Java/Spark). Se valida el contrato de columnas con `tests/test_schema_contract.py`. |
| Terraform | `fmt -check`, `init -backend=false` y `validate` (sin credenciales). |

## Cómo reproducirla

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate   ·   Linux/Mac/CloudShell: source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -v
```

> En Windows, si `pip` falla con *"Windows Long Path support"*, cree el venv en una ruta corta (por ejemplo `C:\e2v`).

## Resultados

### Terraform

```text
terraform fmt -check -recursive   → OK (antes de la corrección: athena.tf, catalog.tf, compute.tf, versions.tf mal formateados)
terraform validate                → Success! (avisos: hash_key/range_key deprecados en DynamoDB)
```

### pytest (14/14)

```text
tests/test_lambda_helpers.py::test_logical_errors_supports_dictionary PASSED
tests/test_lambda_helpers.py::test_raw_key_is_deterministic PASSED
tests/test_lambda_helpers.py::test_fixture_item_shape PASSED
tests/test_lambda_helpers.py::test_validate_payload_rejects_empty_response PASSED
tests/test_lambda_helpers.py::test_run_id_rejects_path_characters PASSED
tests/test_lambda_helpers.py::test_api_key_prefers_environment_variable PASSED
tests/test_lambda_helpers.py::test_api_key_falls_back_to_ssm PASSED
tests/test_pipeline_simulation.py::test_full_ingestion_writes_raw_dynamodb_and_starts_glue PASSED
tests/test_pipeline_simulation.py::test_api_logical_error_marks_run_failed_and_writes_nothing PASSED
tests/test_pipeline_simulation.py::test_empty_response_is_rejected PASSED
tests/test_pipeline_simulation.py::test_second_invocation_while_glue_running_does_not_fail PASSED
tests/test_pipeline_simulation.py::test_retries_stop_when_lambda_is_out_of_time PASSED
tests/test_query_templates.py::test_query_templates_are_fully_rendered PASSED
tests/test_schema_contract.py::test_glue_output_matches_catalog PASSED
14 passed
```

### Respuesta de la Lambda en una corrida simulada

```json
{
  "run_id": "20261209-league-39-season-2024",
  "league_id": 39,
  "season": 2024,
  "counts": { "fixtures": 4, "teams": 4, "standings": 1 },
  "raw_bytes": { "fixtures": 3057, "teams": 1639, "standings": 2312 },
  "dynamodb_fixture_items": 4,
  "glue_job_run_id": "jr_ee3142ca…",
  "glue_status": "GLUE_STARTED"
}
```

Objetos creados en S3 `raw/`:

```text
3057  raw/source=api_sports/entity=fixtures/ingestion_date=2026-12-09/run_id=20261209-league-39-season-2024.json
2312  raw/source=api_sports/entity=standings/ingestion_date=2026-12-09/run_id=20261209-league-39-season-2024.json
1639  raw/source=api_sports/entity=teams/ingestion_date=2026-12-09/run_id=20261209-league-39-season-2024.json
```

Ítems en DynamoDB:

```text
FIXTURE#1001  LATEST    Manchester United
FIXTURE#1002  LATEST    Arsenal
FIXTURE#1003  LATEST    Liverpool
FIXTURE#1004  LATEST    Manchester City
RUN#20261209-league-39-season-2024  METADATA  GLUE_STARTED
```

## Lo que la simulación **no** demuestra

- Que los permisos IAM reales alcancen (moto no evalúa políticas).
- La ejecución real del job de Glue ni los bytes reales que escanea Athena.
- La cobertura real del plan de API-Football.

Eso se valida desplegando con la [guía desde cero](../docs/GUIA_DESDE_CERO.md).
