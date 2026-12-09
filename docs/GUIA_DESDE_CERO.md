# Guía desde cero: E2_EQ01, lago de datos deportivos en AWS

Esta guía explica **cómo funciona** el proyecto y **cómo abrirlo, desplegarlo, probarlo y borrarlo** partiendo de cero. Tiempo estimado: 30–45 minutos. Costo de una prueba completa: unos centavos de dólar, si se destruye al terminar.

---

## 1. Cómo funciona (en 1 minuto)

```text
 03:10 UTC diario
 EventBridge Scheduler ──► Lambda "ingest" ──► API-Football (3 GET: fixtures, teams, standings)
                              │
                              ├──► S3  raw/        JSON original + metadatos (capa bronce)
                              ├──► DynamoDB        último estado de cada partido + control de corridas
                              └──► Glue Spark job ──► S3 curated/  Parquet particionado (capa plata)
                                                         │
                                       Glue Data Catalog ┴──► Athena (SQL) ──► S3 athena-results/
```

| Pieza | Qué hace | Archivo |
|---|---|---|
| **EventBridge Scheduler** | Dispara la ingesta cada día. Si falla, reintenta 3 veces y después manda el evento a una cola SQS (DLQ). | `infrastructure/terraform/compute.tf` |
| **Lambda `ingest`** | Pide los datos al API, valida que no haya errores, guarda el JSON en `raw/`, actualiza DynamoDB y arranca Glue. | `src/lambda_ingest/app.py` |
| **S3 (un bucket, 3 capas)** | `raw/` (original), `curated/` (Parquet), `athena-results/`. Cifrado, sin acceso público y con lifecycle para abaratar. | `storage.tf` |
| **DynamoDB** | Consulta operacional rápida: `FIXTURE#<id>` y `RUN#<id>`. | `dynamodb.tf` |
| **Glue job** | Convierte el JSON en tablas planas (`fixtures`, `teams`, `standings`), quita duplicados y escribe Parquet. | `src/glue/raw_to_curated.py` |
| **Glue Catalog + Athena** | Define las tablas (con *partition projection*) y permite consultarlas con SQL. Límite de 100 MiB por consulta. | `catalog.tf`, `athena.tf`, `athena/queries/` |
| **IAM** | Un rol por servicio y 4 roles humanos: Dueño, Ingeniero, Analista y Auditor. | `iam.tf`, `access_roles.tf` |

Para verlo de forma visual, abre **[`docs/presentacion.html`](presentacion.html)** en el navegador (doble clic sobre el archivo).

---

## 2. Lo que necesitas antes de empezar

1. **Cuenta de AWS** con permisos para IAM, S3, Lambda, Scheduler, SQS, DynamoDB, Glue, Athena y CloudWatch. La cuenta del curso sirve.
2. **API key de API-Football**: regístrate en <https://dashboard.api-football.com/register>. El plan gratuito da 100 peticiones al día, y este proyecto usa 3. En el *dashboard*, confirma que la temporada **2024** de la **Premier League (id 39)** está disponible.
3. *(Recomendado)* Un **AWS Budget** de USD 5: Billing → Budgets → Create budget.
4. El código. Hay dos formas:
   - `git clone https://github.com/miguelphellps2019-tech/E2_EQ01.git`, o
   - en GitHub: **Code → Download ZIP**.

> No necesitas instalar nada en tu PC: todo se hace en **AWS CloudShell**, la terminal que trae la consola de AWS.

---

## 3. Abrir el proyecto en AWS CloudShell

1. Entra a la consola de AWS y elige la región **us-east-1 (N. Virginia)** arriba a la derecha.
2. Abre **CloudShell** con el ícono `>_` de la barra superior.
3. Sube el código con una de estas opciones:
   - **Opción A: git.** Ejecuta:
     ```bash
     git clone https://github.com/miguelphellps2019-tech/E2_EQ01.git
     cd E2_EQ01
     ```
   - **Opción B: ZIP.** Ve a *Actions → Upload file*, elige `E2_EQ01.zip` y ejecuta:
     ```bash
     unzip E2_EQ01.zip && cd E2_EQ01
     ```
4. Prepara el entorno:
   ```bash
   bash scripts/cloudshell_setup.sh   # instala Terraform 1.9.8, boto3/pytest y muestra tu identidad AWS
   source ~/.bashrc
   ```
   **Resultado esperado:** una tabla con tu `Account` y tu `Arn`, y el mensaje `Listo.`

---

## 4. Guardar la API key: elige UNA opción

| Opción | Cómo | Ventaja | Desventaja |
|---|---|---|---|
| **A. SSM** (más segura) | `./scripts/bootstrap_api_key.sh us-east-1 /e2/eq01/api-sports/key` y después, cuando `deploy.sh` pida la clave, presiona **Enter** sin escribir nada. | La clave no queda en el estado de Terraform ni en Lambda. | No funciona si una SCP bloquea `ssm:PutParameter` (pasa en la cuenta del curso). |
| **B. Variable de Terraform** | Pega la clave cuando `deploy.sh` la pida; no se muestra en pantalla. | Funciona aunque SSM esté bloqueado. | La clave queda en `terraform.tfstate` y en la configuración de Lambda. **No compartas el `.tfstate`.** |

Si con la opción A ves `AccessDeniedException ... ssm:PutParameter ... service control policy`, usa la B.

---

## 5. Desplegar la infraestructura

```bash
./scripts/deploy.sh
```

1. Pide la API key (opción B) o presiona Enter (opción A).
2. Corre `terraform fmt`, `init` y `validate`, y muestra el **plan**: 42 recursos para crear.
3. Escribe **`yes`** para aplicar.

**Resultado esperado** (2–4 minutos):

```text
Apply complete! Resources: 42 added, 0 changed, 0 destroyed.
Outputs:
bucket_name = "e2-eq01-api-sports-<cuenta>-<sufijo>"
lambda_function_name = "e2-eq01-api-sports-ingest"
glue_job_name = "e2-eq01-api-sports-raw-to-curated"
...
```

---

## 6. Ejecutar el pipeline sin esperar al horario

```bash
./scripts/trigger_pipeline.sh
```

Invoca la Lambda, imprime su respuesta y espera a que Glue termine:

```text
{"run_id": "20261209-league-39-season-2024", "counts": {"fixtures": 380, "teams": 20, "standings": 1}, ...
 "glue_status": "GLUE_STARTED"}
Esperando Glue job .../jr_...
Glue state: RUNNING
...
Glue state: SUCCEEDED
Pipeline terminado.
```

Glue tarda entre 2 y 5 minutos, porque arranca un clúster Spark.

---

## 7. Consultar con Athena y medir los bytes

```bash
python3 scripts/run_athena_queries.py
```

Ejecuta las 3 consultas de `athena/queries/` y guarda en `evidencias/` lo siguiente:
- `athena-query-metrics.md` y `.csv`, con los **bytes escaneados exactos** (`DataScannedInBytes`), el tiempo y el ExecutionId.
- `01_home_win_rate-results.csv`, `02_goals_by_month-results.csv` y `03_reconcile_standings-results.csv`.

| Consulta | Qué responde |
|---|---|
| 01 Home win rate | % de victorias como local de cada equipo |
| 02 Goals by month | Partidos, goles y promedio por mes |
| 03 Reconcile standings | ¿Los puntos oficiales coinciden con los calculados desde los partidos? (`point_difference` debe ser 0) |

---

## 8. Verificar cada servicio en la consola

| Servicio | Dónde mirar | Qué deberías ver |
|---|---|---|
| S3 | S3 → bucket `e2-eq01-api-sports-…` | Carpetas `raw/`, `curated/` y `athena-results/`; dentro de `curated/fixtures/league_id=39/season=2024/event_month=2024-08/`, archivos `.parquet` |
| Lambda | Lambda → `…-ingest` → Monitor → View CloudWatch logs | `Inicio de ingesta…` e `Ingesta iniciada correctamente…` |
| DynamoDB | DynamoDB → Tables → `…-operational` → Explore items | `FIXTURE#…` (unos 380) y `RUN#…` |
| Glue | Glue → ETL jobs → `…-raw-to-curated` → Runs | Último run en **Succeeded** |
| Athena | Athena → Workgroup `…-wg` → Saved queries | `01-home-win-rate`, `02-goals-by-month` y `03-reconcile-standings` |
| Scheduler | EventBridge → Schedules | `…-daily-ingestion`, **Enabled**, `cron(10 3 * * ? *)` |
| IAM | IAM → Roles, buscar `e2-eq01` | Roles de servicio y los 4 roles humanos |

Para la evidencia automática:

```bash
./scripts/collect_evidence.sh
zip -r evidencias.zip evidencias   # Actions → Download file → /home/cloudshell-user/E2_EQ01/evidencias.zip
```

Las capturas que hay que tomar a mano están en [`evidencias/README.md`](../evidencias/README.md).

---

## 9. Problemas comunes

| Síntoma | Causa probable | Solución |
|---|---|---|
| `AccessDeniedException … ssm:PutParameter` | La SCP del curso bloquea SSM | Usa la opción B del paso 4 |
| Lambda: `ParameterNotFound` | Elegiste la opción A pero no corriste `bootstrap_api_key.sh` | Córrelo, o vuelve a desplegar pegando la clave |
| Lambda: `requests: You have reached the request limit` | Se agotaron las 100 peticiones diarias del plan | Espera al día siguiente (UTC) |
| Lambda: `plan: Free plans do not have access to this season` | La temporada no está incluida en tu plan | Cambia `season` en `terraform.tfvars` a una disponible y vuelve a correr `deploy.sh` |
| Lambda: `devolvió cero registros` | Liga o temporada sin datos | Revisa `league_id`/`season` |
| `glue_status: GLUE_ALREADY_RUNNING` | Ya había un Glue corriendo | No es un error: `trigger_pipeline.sh` espera esa corrida |
| Glue `FAILED` | Revisa el error | CloudWatch → `/aws-glue/jobs/e2-eq01-api-sports/error` |
| Athena devuelve 0 filas | Glue todavía no terminaba o falló | Confirma `SUCCEEDED` en Glue y que existan los `.parquet` en `curated/` |
| Athena: `Bytes scanned limit was exceeded` | La consulta pasó de 100 MiB | Filtra por `league_id`/`season`/`event_month`, o sube `athena_bytes_scanned_cutoff` |
| `terraform: command not found` | Falta el PATH tras la instalación | `source ~/.bashrc` |

---

## 10. Destruir todo al terminar (para no pagar)

Guarda primero las evidencias. Después ejecuta:

```bash
terraform -chdir=infrastructure/terraform destroy        # escribe "yes"
# solo si usaste la opción A (SSM):
aws ssm delete-parameter --region us-east-1 --name /e2/eq01/api-sports/key
```

Comprueba en S3 que el bucket desapareció. `force_destroy_bucket = true` borra también los objetos y sus versiones.

---

## 11. Probarlo en tu PC sin AWS (simulación local)

No necesitas cuenta de AWS ni API key: los servicios se simulan con **moto** y el API con respuestas de ejemplo.

```bash
python -m venv .venv
# Windows (PowerShell):  .venv\Scripts\Activate.ps1
# Linux / Mac:           source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -v
```

Deberías ver **14 passed**. Los detalles están en [`evidencias/SIMULACION_LOCAL.md`](../evidencias/SIMULACION_LOCAL.md).

Para validar Terraform sin desplegar (requiere tener Terraform instalado):

```bash
terraform -chdir=infrastructure/terraform init -backend=false
terraform -chdir=infrastructure/terraform validate
```

---

## 12. Dónde seguir leyendo

- [README](../README.md): requisitos del enunciado y cómo se cumplen
- [Arquitectura](architecture.md) · [Estructura de datos](data_structure.md) · [Costos](costs.md) · [Roles/RACI](roles_raci.md)
- ADR: [ingesta](adr/ADR-001-ingestion-storage.md) · [procesamiento](adr/ADR-002-processing.md) · [acceso](adr/ADR-003-access-governance.md)
- [Revisión de errores](REVISION_ERRORES.md): qué se corrigió y por qué
