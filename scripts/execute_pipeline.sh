#!/bin/bash
set -e

echo "=========================================="
echo "   EJECUCIÓN COMPLETA - DATALAKE METEORITOS"
echo "=========================================="

# Cargar variables de configuración
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/variables.sh"

echo ""
echo "Este script ejecutará el proyecto completo:"
echo "1. Despliegue de infraestructura"
echo "2. Envío de datos a Kinesis"
echo "3. Espera de procesamiento de Firehose"
echo "4. Ejecución de crawler raw"
echo "5. Ejecución de jobs ETL"
echo "6. Ejecución de crawler processed"
echo ""
read -p "¿Continuar? (y/N): " confirm
[[ $confirm != "y" && $confirm != "Y" ]] && echo "Cancelado." && exit 0

# ==========================================
# PASO 1: DESPLIEGUE
# ==========================================
echo ""
echo "=========================================="
echo "[PASO 1/6] Desplegando infraestructura..."
echo "=========================================="
bash "$SCRIPT_DIR/deploy_all.sh"

# ==========================================
# PASO 2: ENVÍO DE DATOS
# ==========================================
echo ""
echo "=========================================="
echo "[PASO 2/6] Enviando datos a Kinesis..."
echo "=========================================="
cd "$SCRIPT_DIR/../producer"
uv run kinesis_producer.py
cd - > /dev/null
echo "✓ Datos enviados"

# ==========================================
# PASO 3: ESPERA FIREHOSE
# ==========================================
echo ""
echo "=========================================="
echo "[PASO 3/6] Esperando procesamiento de Firehose..."
echo "=========================================="
echo "Esperando 2 minutos para que Firehose procese los datos..."
for i in {120..1}; do
    printf "\rTiempo restante: %02d:%02d" $((i/60)) $((i%60))
    sleep 1
done
echo ""
echo "✓ Espera completada"

# ==========================================
# PASO 4: CRAWLER RAW
# ==========================================
echo ""
echo "=========================================="
echo "[PASO 4/6] Ejecutando crawler raw..."
echo "=========================================="
aws glue start-crawler --name $CRAWLER_NAME
echo "Esperando que el crawler termine..."
while true; do
    STATUS=$(aws glue get-crawler --name $CRAWLER_NAME --query 'Crawler.State' --output text)
    if [[ "$STATUS" == "READY" ]]; then
        break
    fi
    echo "Estado del crawler: $STATUS"
    sleep 10
done
echo "✓ Crawler raw completado"

# ==========================================
# PASO 5: JOBS ETL
# ==========================================
echo ""
echo "=========================================="
echo "[PASO 5/6] Ejecutando jobs ETL..."
echo "=========================================="

# Job Hemisphere
echo ""
echo "[1/3] Ejecutando job: meteoritos-hemisphere-aggregation..."
JOBRUN_HEMISPHERE=$(aws glue start-job-run --job-name meteoritos-hemisphere-aggregation --query 'JobRunId' --output text)
echo "Job iniciado con ID: $JOBRUN_HEMISPHERE"
echo "Esperando que el job termine..."
while true; do
    STATUS_H=$(aws glue get-job-run --job-name meteoritos-hemisphere-aggregation --run-id $JOBRUN_HEMISPHERE --query 'JobRun.JobRunState' --output text)
    if [[ "$STATUS_H" == "SUCCEEDED" || "$STATUS_H" == "FAILED" || "$STATUS_H" == "STOPPED" ]]; then
        echo "✓ Job hemisphere: $STATUS_H"
        break
    fi
    echo "Estado job hemisphere: $STATUS_H"
    sleep 15
done

# Job Class
echo ""
echo "[2/2] Ejecutando job: meteoritos-class-aggregation..."
JOBRUN_CLASS=$(aws glue start-job-run --job-name meteoritos-class-aggregation --query 'JobRunId' --output text)
echo "Job iniciado con ID: $JOBRUN_CLASS"
echo "Esperando que el job termine..."
while true; do
    STATUS_C=$(aws glue get-job-run --job-name meteoritos-class-aggregation --run-id $JOBRUN_CLASS --query 'JobRun.JobRunState' --output text)
    if [[ "$STATUS_C" == "SUCCEEDED" || "$STATUS_C" == "FAILED" || "$STATUS_C" == "STOPPED" ]]; then
        echo "✓ Job class: $STATUS_C"
        break
    fi
    echo "Estado job class: $STATUS_C"
    sleep 15
done

echo "✓ Todos los jobs ETL completados"

# ==========================================
# PASO 6: CRAWLER PROCESSED
# ==========================================
echo ""
echo "=========================================="
echo "[PASO 6/6] Ejecutando crawler processed..."
echo "=========================================="
aws glue start-crawler --name $CRAWLER_PROCESSED_NAME
echo "Esperando que el crawler termine..."
while true; do
    STATUS=$(aws glue get-crawler --name $CRAWLER_PROCESSED_NAME --query 'Crawler.State' --output text)
    if [[ "$STATUS" == "READY" ]]; then
        break
    fi
    echo "Estado del crawler: $STATUS"
    sleep 10
done
echo "✓ Crawler processed completado"

# ==========================================
# FINALIZACIÓN
# ==========================================
echo ""
echo "=========================================="
echo "   EJECUCIÓN COMPLETADA"
echo "=========================================="
echo ""
echo "Resumen:"
echo "  Infraestructura desplegada"
echo "  Datos enviados a Kinesis"
echo "  Firehose procesado"
echo "  Crawler raw ejecutado"
echo "  Jobs ETL ejecutados (hemisphere, class)"
echo "  Crawler processed ejecutado"
echo ""
echo "Las tablas están disponibles en Athena:"
echo "  • Base de datos: $DB_NAME"
echo "  • Tablas raw: consultar la tabla 'meteorites_data'"
echo "  • Tablas procesadas: 'by_hemisphere', 'by_class'"
