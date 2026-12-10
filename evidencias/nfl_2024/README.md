# Evidencia de la corrida real: NFL 2024 en AWS (us-east-2)

Corrida del 9 de diciembre de 2026, rama `feat/nfl-steelers`. Aquí están solo los resultados de Athena. La configuración de AWS que genera `collect_evidence.sh` (carpeta `generated/`) **no se sube** porque contiene el ID de la cuenta, los nombres de los recursos y los ARN de los roles. El equipo la conserva fuera del repositorio.

## Resultado

| Paso | Resultado |
|---|---|
| Lambda | 335 partidos, 34 equipos y 32 posiciones. 335 ítems en DynamoDB |
| S3 raw | 3 archivos JSON (331 KB) |
| Glue | `SUCCEEDED` en 65 s |
| S3 curated | 9 archivos Parquet (98 KB), particionados por liga, temporada y mes |
| Athena | 3 de 3 consultas `SUCCEEDED`, con 9–13 KB escaneados cada una (`athena-query-metrics.md`) |

## Causa confirmada de los fallos anteriores de Glue

Las corridas que fallaron registraron este error:

```
...raw-to-curated-role/GlueJobRunnerSession is not authorized to perform:
s3:PutObject on resource: "arn:aws:s3:::<bucket>/curated_$folder$"
```

Spark escribe el marcador `curated_$folder$`, que queda fuera de la ruta `curated/*` que estaba permitida. Por eso el rol de Glue recibió acceso a todo el bucket del proyecto (commit `5805e49`), y la corrida siguiente terminó en `SUCCEEDED`.

## Consultas

- **01: bitácora de los Steelers** (`01_team_game_log-results.csv`). Incluye 3 partidos de pretemporada, 17 de temporada regular (10-7) y la derrota 14-28 en Wild Card ante Baltimore.
- **02: puntos por mes** (`02_points_by_month-results.csv`). Promedio de puntos por partido en la liga y puntos de los Steelers en cada mes.
- **03: conciliación con la tabla oficial** (`03_reconcile_standings-results.csv`). El récord calculado de los Steelers coincide con el oficial (10-7, diferencia 0). En otros equipos, el cálculo cuenta de 1 a 4 partidos menos que la tabla oficial: son unos 16 partidos de la liga que la consulta no tomó como terminados. Probablemente tienen otro código de estado en la API o les falta el marcador. Se pueden revisar en el JSON original de `raw/`.
