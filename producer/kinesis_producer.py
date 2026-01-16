import boto3
import json
import time
import sys
import os
from loguru import logger

STREAM_NAME = 'meteoritos-stream'
REGION = 'us-east-1'
INPUT_FILE = '../data/Meteorite_Landings.json'

kinesis = boto3.client('kinesis', region_name=REGION)

def clean_data(row, columns):
    item = dict(zip(columns, row))
    year_raw = item.get('year')
    year_clean = year_raw.split('-')[0] if year_raw else None
    mass = float(item.get('mass (g)') or 0)
    return {
        "name": item.get('name'),
        "id": item.get('id'),
        "class": item.get('recclass'),
        "mass": mass,
        "year": year_clean,
        "lat": float(item.get('reclat') or 0),
        "lon": float(item.get('reclong') or 0),
        "fall": item.get('fall')
    }

def run_producer():
    logger.info(f"--- Productor Meteoritos -> {STREAM_NAME} ---")
    script_dir = os.path.dirname(os.path.abspath(__file__))
    data_file = os.path.join(script_dir, INPUT_FILE)
    
    try:
        with open(data_file, 'r', encoding='utf-8') as f:
            content = json.load(f)
    except FileNotFoundError:
        logger.error(f"No se encuentra '{data_file}'")
        sys.exit(1)
    
    columns = [col['name'] for col in content['meta']['view']['columns']]
    data = content['data']
    logger.info(f"Total registros: {len(data)}")
    
    records_sent = 0
    
    for row in data:
        try:
            payload = clean_data(row, columns)
            partition_key = str(payload.get('class', 'Unknown'))
            
            # Envío individual para simular streaming real
            kinesis.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(payload),
                PartitionKey=partition_key
            )
            
            records_sent += 1
            
            # Log cada 100 registros
            if records_sent % 100 == 0:
                logger.info(f"Enviados: {records_sent}")
            
            # Pequeña pausa para simular tráfico realista
            time.sleep(0.01)
            
        except KeyboardInterrupt:
            logger.warning("Interrumpido por usuario")
            break
        except Exception as e:
            logger.error(f"Error en registro {records_sent + 1}: {e}")
    
    logger.success(f"--- Fin. Total: {records_sent} ---")

if __name__ == '__main__':
    run_producer()
