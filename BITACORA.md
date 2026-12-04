# Bitácora técnica — Olist Lakehouse Medallion

### Día 0 — 2026-12-04 — Preparación del entorno

- **Qué hice:** Creé y cloné el repositorio local con estructura de carpetas (`src`, `tests`, `notebooks`, `data`, `.github/workflows`), armé el entorno virtual en Python 3.13.7 con las dependencias base (`pandas`, `boto3`, `moto[server]`, `awscli`, `pytest`, `ruff`), descargué las 4 tablas core de Olist, validé Databricks Free Edition (PySpark, Delta Lake, Volumes y Jobs) y probé S3 local con `moto_server` + AWS CLI.
- **Qué decidí y por qué:** Moví el repositorio de Google Drive a un directorio local (`Desktop\Proyectos`) para evitar conflictos de sincronización con `.venv` y `.git`. Elegí trabajar directamente en Databricks Free Edition tras confirmar soporte de Delta y Jobs, y usar `moto_server` en Python para emular AWS S3 a costo cero, sin tarjeta y sin dependencias pesadas.
- **Qué alternativa descarté:** Descarté el Plan B (Spark en Colab/local) porque Databricks Free Edition cubrió todos los checks, y descarté LocalStack (requiere Docker) y AWS Free Tier (exige tarjeta de crédito).
- **Qué falló y cómo lo corregí:** Al ejecutar `aws` en PowerShell apareció `File association not found for extension .py` porque `awscli` instalado por `pip` buscaba una asociación de sistema para `.py`. Lo resolví definiendo la función de sesión `function aws { python "$env:VIRTUAL_ENV\Scripts\aws" @args }` para forzar la ejecución con el Python del `.venv`.
- **Número medido:** Volúmenes base validados en las 4 tablas fuente de Olist — `orders`: 99.441 filas, `order_items`: 112.650 filas, `customers`: 99.441 filas, `products`: 32.951 filas (total: 344.483 registros crudos).
