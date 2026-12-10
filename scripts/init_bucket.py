import os, time, boto3
from botocore.exceptions import ClientError
s3 = boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'], region_name='us-east-1')
for i in range(60):
    try:
        buckets = {b['Name'] for b in s3.list_buckets()['Buckets']}
        if 'lake' not in buckets:
            s3.create_bucket(Bucket='lake')
        print('lake bucket ready', flush=True)
        break
    except Exception as e:
        print(f'waiting for MinIO: {type(e).__name__}', flush=True)
        time.sleep(2)
else:
    raise SystemExit('MinIO initialization failed')
