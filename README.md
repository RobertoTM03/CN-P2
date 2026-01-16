# DataLake de Meteoritos en AWS

## Información del Proyecto

**Autor:** Roberto Tejero Martín  
**Universidad:** Universidad de Las Palmas de Gran Canaria (ULPGC)  
**Asignatura:** Computación en la Nube (2025-2026)

---

## Descripción del Proyecto

Sistema de procesamiento y análisis de datos de meteoritos implementado con arquitectura serverless en AWS. El pipeline ingiere datos históricos de la NASA sobre impactos de meteoritos (45,716 registros), los procesa en tiempo real mediante Lambda, los almacena en S3 con particionamiento dinámico, y genera agregaciones mediante jobs ETL de AWS Glue. Los datos procesados están disponibles para consultas SQL mediante Athena.

**Dataset:** [Meteorite Landings - NASA](https://data.nasa.gov/dataset/meteorite-landings)

> **Nota:** El dataset original se modificó ligeramente para eliminar registros con valores null y clases con muy pocos registros, mejorando la calidad de los datos para la simulación.

---

## Componentes del Sistema

### Ingesta y Procesamiento en Tiempo Real
- **Kinesis Data Stream**: Recepción de eventos de meteoritos
- **Lambda (firehose_transform.py)**: Enriquecimiento con campos calculados (hemisferio, tamaño, timestamp)
- **Kinesis Firehose**: Entrega a S3 con particionamiento dinámico por fecha

### Almacenamiento y Catalogación
- **S3**: Data Lake organizado en capas raw/processed
- **Glue Crawler**: Descubrimiento automático de esquemas y actualización del catálogo
- **Glue Data Catalog**: Metadatos centralizados para Athena y Spark

### Procesamiento Batch
- **Glue ETL Jobs**: 
  - `meteoritos_aggregation_by_hemisphere.py` - Agregación Norte/Sur
  - `meteoritos_aggregation_by_class.py` - Agregación por tipo de meteorito
- **Formato de salida**: Parquet con compresión Snappy

### Consultas
- **Athena**: Motor SQL sobre S3 para análisis interactivo

---

## Estructura del Proyecto

```
CN-P2-Privado/
├── data/                       # Dataset de meteoritos
│   ├── Meteorite_Landings.json
│   └── Meteorite_Landings_original.json
├── glue/                       # Scripts ETL para AWS Glue
│   ├── meteoritos_aggregation_by_hemisphere.py
│   └── meteoritos_aggregation_by_class.py
├── lambda/                     # Función de transformación en tiempo real
│   └── firehose_transform.py
├── producer/                   # Simulador de streaming de datos
│   └── kinesis_producer.py
├── scripts/                    # Scripts de orquestación (Bash)
│   ├── variables.sh            # Carga de variables
│   ├── deploy_all.sh           # Despliegue completo de infraestructura
│   ├── execute_pipeline.sh     # Ejecución automática del pipeline completo
│   └── cleanup.sh              # Eliminación de todos los recursos
├── pyproject.toml              # Dependencias Python (boto3, loguru)
└── README.md                   # Este archivo
```

### Descripción de Carpetas

| Carpeta | Contenido |
|---------|-----------|
| `data/` | Dataset JSON de la NASA listo para la simulación (+35,000 registros) |
| `glue/` | Scripts PySpark que ejecutan en Glue para generar agregaciones en formato Parquet. |
| `lambda/` | Código Python que enriquece cada registro en tiempo real (calc_hemisphere, calc_size, timestamps). |
| `producer/` | Script que simula streaming enviando registros uno a uno a Kinesis (con pausa de 0.01s). |
| `scripts/` | Scripts Bash para deploy, ejecución y limpieza. |

---

## Guía de Ejecución

### Prerrequisitos

```bash
# AWS CLI configurado con credenciales
aws configure

# Python 3.12+ y uv instalado
python --version
uv --version
```

### Opción 1: Ejecución Automática Completa

El script `execute_pipeline.sh` ejecuta todo el flujo de principio a fin:

```bash
bash scripts/execute_pipeline.sh
```

**Pasos que ejecuta automáticamente:**
1. Despliega infraestructura (S3, Kinesis, Lambda, Firehose, Glue)
2. Envía registros a Kinesis (streaming simulado) con el productor.
3. Espera 2 minutos para que Firehose procese los datos
4. Ejecuta crawler sobre datos raw
5. Ejecuta jobs ETL (hemisphere y class)
6. Ejecuta crawler sobre datos procesados

**Duración total:** ~20-25 minutos

---

### Opción 2: Ejecución Manual Paso a Paso

#### Paso 1: Desplegar Infraestructura

```bash
bash scripts/deploy_all.sh
```

Crea:
- Bucket S3 con estructura de carpetas (raw, processed, scripts, config, errors)
- Kinesis Data Stream con 1 shard
- Lambda para transformación
- Firehose conectado a Kinesis → Lambda → S3
- Base de datos Glue y crawlers
- 2 jobs ETL de Glue

**Duración:** ~2-3 minutos

#### Paso 2: Enviar Datos a Kinesis

```bash
cd producer
uv run kinesis_producer.py
```

Envía los +35000 registros simulando streaming (1 registro cada 0.01s, log cada 100).

**Duración:** ~90 minutos

#### Paso 3: Esperar Procesamiento de Firehose

Firehose acumula datos durante ~60 segundos antes de escribir a S3. Espera al menos 2 minutos.

```bash
# Opcional: verificar datos en S3
aws s3 ls s3://datalake-meteoritos-<ACCOUNT_ID>/raw/meteorites_data/ --recursive
```

#### Paso 4: Ejecutar Crawler sobre Datos Raw

```bash
aws glue start-crawler --name meteoritos-raw-crawler

# Monitorear estado
aws glue get-crawler --name meteoritos-raw-crawler --query 'Crawler.State'
```

Descubre el esquema JSON y crea la tabla `meteorites_data` en el catálogo.

**Duración:** ~2-3 minutos

#### Paso 5: Ejecutar Jobs ETL de Glue

```bash
# Job 1: Agregación por hemisferio
aws glue start-job-run --job-name meteoritos-hemisphere-aggregation

# Job 2: Agregación por clase
aws glue start-job-run --job-name meteoritos-class-aggregation

# Monitorear estado
aws glue get-job-runs --job-name meteoritos-hemisphere-aggregation --max-results 1
```

Generan archivos Parquet en `s3://.../processed/by_hemisphere/` y `by_class/`.

**Duración:** ~3-5 minutos por job

#### Paso 6: Ejecutar Crawler sobre Datos Procesados

```bash
aws glue start-crawler --name meteoritos-processed-crawler

# Monitorear estado
aws glue get-crawler --name meteoritos-processed-crawler --query 'Crawler.State'
```

Descubre las tablas Parquet y las registra en el catálogo de Glue.

**Duración:** ~2 minutos
