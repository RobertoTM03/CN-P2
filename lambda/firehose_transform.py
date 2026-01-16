import json
import base64
import datetime

def lambda_handler(event, context):
    output = []
    for record in event['records']:
        try:
            payload = base64.b64decode(record['data']).decode('utf-8')
            data = json.loads(payload)
            
            processing_time = datetime.datetime.now(datetime.timezone.utc)
            processing_date = processing_time.strftime('%Y-%m-%d')
            
            mass = float(data.get('mass', 0))
            if mass < 1000: size = "Small"
            elif mass < 10000: size = "Medium"
            elif mass < 100000: size = "Large"
            else: size = "Massive"
            
            lat = float(data.get('lat', 0))
            hemisphere = "North" if lat >= 0 else "South"
            
            data['calc_size'] = size
            data['calc_hemisphere'] = hemisphere
            data['processing_timestamp'] = processing_time.isoformat()
            
            data_str = json.dumps(data) + "\n"
            
            output.append({
                'recordId': record['recordId'],
                'result': 'Ok',
                'data': base64.b64encode(data_str.encode('utf-8')).decode('utf-8'),
                'metadata': {'partitionKeys': {'processing_date': processing_date}}
            })
        except Exception as e:
            print(f"Error: {e}")
            output.append({'recordId': record['recordId'], 'result': 'ProcessingFailed', 'data': record['data']})
    
    return {'records': output}
