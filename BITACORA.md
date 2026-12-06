# Bitácora técnica — Olist Lakehouse Medallion

### Día 0 — 2026-12-04 — Preparación del entorno

- **Qué hice:** Creé y cloné el repositorio local con estructura de carpetas (`src`, `tests`, `notebooks`, `data`, `.github/workflows`), armé el entorno virtual en Python 3.13.7 con las dependencias base (`pandas`, `boto3`, `moto[server]`, `awscli`, `pytest`, `ruff`), descargué las 4 tablas core de Olist, validé Databricks Free Edition (PySpark, Delta Lake, Volumes y Jobs) y probé S3 local con `moto_server` + AWS CLI.
- **Qué decidí y por qué:** Moví el repositorio de Google Drive a un directorio local (`Desktop\Proyectos`) para evitar conflictos de sincronización con `.venv` y `.git`. Elegí trabajar directamente en Databricks Free Edition tras confirmar soporte de Delta y Jobs, y usar `moto_server` en Python para emular AWS S3 a costo cero, sin tarjeta y sin dependencias pesadas.
- **Qué alternativa descarté:** Descarté el Plan B (Spark en Colab/local) porque Databricks Free Edition cubrió todos los checks, y descarté LocalStack (requiere Docker) y AWS Free Tier (exige tarjeta de crédito).
- **Qué falló y cómo lo corregí:** Al ejecutar `aws` en PowerShell apareció `File association not found for extension .py` porque `awscli` instalado por `pip` buscaba una asociación de sistema para `.py`. Lo resolví definiendo la función de sesión `function aws { python "$env:VIRTUAL_ENV\Scripts\aws" @args }` para forzar la ejecución con el Python del `.venv`.
- **Número medido:** Volúmenes base validados en las 4 tablas fuente de Olist — `orders`: 99.441 filas, `order_items`: 112.650 filas, `customers`: 99.441 filas, `products`: 32.951 filas (total: 344.483 registros crudos).

### Día 1 — 2026-12-06 — Particionado temporal y landing S3 simulado

- **Qué hice:** Desarrollé `src/ingest_to_s3.py` en la rama `feature/s3-incremental-ingestion` para cortar los 4 CSVs de Olist en una ventana de 6 meses (carga histórica `2018-01/02` + 4 lotes incrementales mensuales hasta `2018-06`), subirlos vía `boto3` a `s3://olist-raw` en `moto_server` y dejar creado `s3://olist-quarantine`. Validé los archivos con AWS CLI y verifiqué la idempotencia re-ejecutando el script completo.
- **Qué decidí y por qué:** Usé particionamiento estilo Hive (`tabla/year=YYYY/month=MM/`) e intervalos semiabiertos `[inicio, fin)` para compatibilidad directa con Spark/Databricks y para evitar pérdida o duplicación de registros en los bordes de mes. Hice idempotente la creación de buckets con `head_bucket`.
- **Qué alternativa descarté:** Descarté procesar los 2 años completos de Olist lote por lote y descarté fechas cerradas (`<= fin_de_mes`), que suelen dejar afuera registros con timestamp posterior a `00:00:00` del último día.
- **Qué falló y cómo lo corregí:** Al correr el linter `ruff check src/ingest_to_s3.py`, falló con regla `I001` por ordenamiento de imports (`import` mezclados con `from ... import`). Lo corregí automáticamente con `ruff check --fix src/ingest_to_s3.py` y validé nuevamente hasta obtener `All checks passed!`.
- **Número medido:** 20 archivos subidos (4 tablas × 5 lotes, 152.695 filas en total: `orders`=41.187, `order_items`=47.075, `customers`=41.187, `products`=23.246) | Tiempo de particionado y carga a S3: **2,99 s** en la primera corrida (con creación de buckets) y **2,56 s** en la re-ejecución idempotente (mismos 20 archivos sobrescritos sin duplicados).
