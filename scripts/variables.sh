#!/bin/bash
export AWS_REGION="us-east-1"
export ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export ROLE_ARN=$(aws iam get-role --role-name LabRole --query 'Role.Arn' --output text)
export BUCKET_NAME="datalake-meteoritos-${ACCOUNT_ID}"
export STREAM_NAME="meteoritos-stream"
export FIREHOSE_NAME="meteoritos-delivery-stream"
export LAMBDA_NAME="meteoritos-firehose-lambda"
export DB_NAME="meteoritos_db"
export TABLE_NAME="meteoritos_raw"
export CRAWLER_NAME="meteoritos-raw-crawler"
export CRAWLER_PROCESSED_NAME="meteoritos-processed-crawler"

echo "=============================================="
echo "Variables cargadas"
echo "=============================================="
