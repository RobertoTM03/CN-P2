#!/bin/bash

# Cargar variables de configuración
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/variables.sh"

echo "=== LIMPIEZA DE RECURSOS ==="
read -p "¿Eliminar todos los recursos? (y/N): " confirm
[[ $confirm != "y" && $confirm != "Y" ]] && echo "Cancelado." && exit 0

# Eliminar Glue Jobs
aws glue delete-job --job-name meteoritos-hemisphere-aggregation 2>/dev/null || true
aws glue delete-job --job-name meteoritos-class-aggregation 2>/dev/null || true

# Eliminar Glue Crawlers y Database
aws glue delete-crawler --name $CRAWLER_NAME 2>/dev/null || true
aws glue delete-crawler --name $CRAWLER_PROCESSED_NAME 2>/dev/null || true
aws glue delete-database --name $DB_NAME 2>/dev/null || true

# Eliminar Firehose, Lambda y Kinesis
aws firehose delete-delivery-stream --delivery-stream-name $FIREHOSE_NAME 2>/dev/null || true
aws lambda delete-function --function-name $LAMBDA_NAME 2>/dev/null || true
aws kinesis delete-stream --stream-name $STREAM_NAME 2>/dev/null || true

# Eliminar Bucket S3 (incluyendo todo el contenido)
echo "Eliminando bucket S3 y todo su contenido..."
aws s3 rb s3://$BUCKET_NAME --force 2>/dev/null || true

echo "Limpieza completada"