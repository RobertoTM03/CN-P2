#!/bin/bash
set -e

echo "=========================================="
echo "   DESPLEGANDO TODOS LOS COMPONENTES - DATALAKE METEORITOS"
echo "=========================================="

# Cargar variables de configuración
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/variables.sh"

# ==========================================
# 1. S3
# ==========================================
echo "[1/5] Configurando S3..."
aws s3 mb "s3://$BUCKET_NAME" --region $AWS_REGION 2>/dev/null || echo "Bucket ya existe."

aws s3api put-object --bucket $BUCKET_NAME --key raw/
aws s3api put-object --bucket $BUCKET_NAME --key raw/meteorites_data/
aws s3api put-object --bucket $BUCKET_NAME --key processed/
aws s3api put-object --bucket $BUCKET_NAME --key scripts/
aws s3api put-object --bucket $BUCKET_NAME --key errors/
aws s3api put-object --bucket $BUCKET_NAME --key queries/

echo "S3 configurado"

# ==========================================
# 2. KINESIS
# ==========================================
echo "[2/5] Configurando Kinesis..."
aws kinesis create-stream --stream-name $STREAM_NAME --shard-count 1 2>/dev/null || echo "Stream ya existe."
aws kinesis wait stream-exists --stream-name $STREAM_NAME
echo "Kinesis configurado"

# ==========================================
# 3. LAMBDA
# ==========================================
echo "[3/5] Configurando Lambda..."
LAMBDA_DIR="$SCRIPT_DIR/../lambda"
ZIP_FILE="$LAMBDA_DIR/function.zip"

cd "$LAMBDA_DIR"
zip -j "$ZIP_FILE" firehose_transform.py
cd - > /dev/null

aws lambda delete-function --function-name $LAMBDA_NAME 2>/dev/null || true

aws lambda create-function \
    --function-name $LAMBDA_NAME \
    --runtime python3.12 \
    --role $ROLE_ARN \
    --handler firehose_transform.lambda_handler \
    --zip-file "fileb://$ZIP_FILE" \
    --timeout 60 \
    --memory-size 128

sleep 5
echo "Lambda configurada"

# ==========================================
# 4. FIREHOSE
# ==========================================
echo "[4/5] Configurando Firehose..."
LAMBDA_ARN=$(aws lambda get-function --function-name $LAMBDA_NAME --query 'Configuration.FunctionArn' --output text)

aws firehose delete-delivery-stream --delivery-stream-name $FIREHOSE_NAME 2>/dev/null || true
sleep 10

aws firehose create-delivery-stream \
    --delivery-stream-name $FIREHOSE_NAME \
    --delivery-stream-type KinesisStreamAsSource \
    --kinesis-stream-source-configuration "KinesisStreamARN=arn:aws:kinesis:$AWS_REGION:$ACCOUNT_ID:stream/$STREAM_NAME,RoleARN=$ROLE_ARN" \
    --extended-s3-destination-configuration '{
        "BucketARN": "arn:aws:s3:::'"$BUCKET_NAME"'",
        "RoleARN": "'"$ROLE_ARN"'",
        "Prefix": "raw/meteorites_data/processing_date=!{partitionKeyFromLambda:processing_date}/",
        "ErrorOutputPrefix": "errors/!{firehose:error-output-type}/",
        "BufferingHints": {"SizeInMBs": 64, "IntervalInSeconds": 60},
        "DynamicPartitioningConfiguration": {"Enabled": true, "RetryOptions": {"DurationInSeconds": 300}},
        "ProcessingConfiguration": {
            "Enabled": true,
            "Processors": [{
                "Type": "Lambda",
                "Parameters": [
                    {"ParameterName": "LambdaArn", "ParameterValue": "'"$LAMBDA_ARN"'"},
                    {"ParameterName": "BufferSizeInMBs", "ParameterValue": "1"},
                    {"ParameterName": "BufferIntervalInSeconds", "ParameterValue": "60"}
                ]
            }]
        }
    }'

echo "Firehose configurado"

# ==========================================
# 5. GLUE
# ==========================================
echo "[5/5] Configurando Glue..."
GLUE_DIR="$SCRIPT_DIR/../glue"

# Subir scripts de Glue a S3
echo "Subiendo scripts de Glue a S3..."
aws s3 cp "$GLUE_DIR/meteoritos_aggregation_by_hemisphere.py" "s3://$BUCKET_NAME/scripts/"
aws s3 cp "$GLUE_DIR/meteoritos_aggregation_by_class.py" "s3://$BUCKET_NAME/scripts/"

# Crear base de datos
aws glue create-database --database-input "{\"Name\":\"$DB_NAME\"}" 2>/dev/null || echo "DB existe."

# Crear crawlers
echo "Creando crawler para datos raw..."
aws glue delete-crawler --name $CRAWLER_NAME 2>/dev/null || true
sleep 2
aws glue create-crawler --name $CRAWLER_NAME --role $ROLE_ARN --database-name $DB_NAME \
    --targets "{\"S3Targets\": [{\"Path\": \"s3://$BUCKET_NAME/raw/meteorites_data/\"}]}"

echo "Creando crawler para datos procesados..."
aws glue delete-crawler --name $CRAWLER_PROCESSED_NAME 2>/dev/null || true
sleep 2
aws glue create-crawler --name $CRAWLER_PROCESSED_NAME --role $ROLE_ARN --database-name $DB_NAME \
    --targets "{\"S3Targets\": [{\"Path\": \"s3://$BUCKET_NAME/processed/\"}]}"

# --- Job By Hemisphere ---
echo "Creando job: meteoritos-hemisphere-aggregation..."
aws glue delete-job --job-name meteoritos-hemisphere-aggregation 2>/dev/null || true
aws glue create-job --name meteoritos-hemisphere-aggregation --role $ROLE_ARN \
    --command '{"Name": "glueetl", "ScriptLocation": "s3://'"$BUCKET_NAME"'/scripts/meteoritos_aggregation_by_hemisphere.py", "PythonVersion": "3"}' \
    --default-arguments '{"--database": "'"$DB_NAME"'", "--table_name": "meteorites_data", "--output_path": "s3://'"$BUCKET_NAME"'/processed/by_hemisphere/", "--job-language": "python", "--continuous-log-logGroup": "/aws-glue/jobs/output", "--enable-continuous-cloudwatch-log": "true", "--enable-continuous-log-filter": "true", "--enable-metrics": "true"}' \
    --glue-version "4.0" --number-of-workers 2 --worker-type "G.1X"


# --- Job By Class ---
echo "Creando job:  meteoritos-class-aggregation..."
aws glue delete-job --job-name meteoritos-class-aggregation 2>/dev/null || true
aws glue create-job --name meteoritos-class-aggregation --role $ROLE_ARN \
    --command '{"Name": "glueetl", "ScriptLocation": "s3://'"$BUCKET_NAME"'/scripts/meteoritos_aggregation_by_class.py", "PythonVersion": "3"}' \
    --default-arguments '{"--database": "'"$DB_NAME"'", "--table_name": "meteorites_data", "--output_path": "s3://'"$BUCKET_NAME"'/processed/by_class/", "--job-language": "python", "--continuous-log-logGroup": "/aws-glue/jobs/output", "--enable-continuous-cloudwatch-log": "true", "--enable-continuous-log-filter": "true", "--enable-metrics": "true"}' \
    --glue-version "4.0" --number-of-workers 2 --worker-type "G.1X"

echo "Glue configurado (2 jobs: hemisphere, class)"

# ==========================================
# FINALIZACIÓN
# ==========================================
echo "=========================================="
echo "   DESPLIEGUE COMPLETADO"
echo "=========================================="
echo ""
echo "Recursos creados:"
echo "  • S3 Bucket: $BUCKET_NAME"
echo "  • Kinesis Stream: $STREAM_NAME"
echo "  • Firehose: $FIREHOSE_NAME"
echo "  • Lambda: $LAMBDA_NAME"
echo "  • Glue Database: $DB_NAME"
echo "  • Glue Crawler Raw: $CRAWLER_NAME"
echo "  • Glue Crawler Processed: $CRAWLER_PROCESSED_NAME"
echo "  • Glue Jobs: 2 (hemisphere, class)"
echo ""
echo "=========================================="