import boto3
import os
from dotenv import load_dotenv

load_dotenv()

AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION')
BRONZE_BUCKET = os.getenv('S3_BRONZE_BUCKET')

RAW_DIR = 'data/raw'

FILES = [
    'title.basics.tsv.gz',
    'title.ratings.tsv.gz',
    'title.crew.tsv.gz',
    'name.basics.tsv.gz',
]

def upload_raw_files():
    s3 = boto3.client(
        's3',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION,
    )

    for filename in FILES:
        local_path = os.path.join(RAW_DIR, filename)

        if not os.path.exists(local_path):
            print(f'[SKIP] {filename} not found in {RAW_DIR}')
            continue

        s3_key = f'raw/{filename}'
        print(f'[UPLOADING] {filename} → s3://{BRONZE_BUCKET}/{s3_key}')

        s3.upload_file(
            Filename=local_path,
            Bucket=BRONZE_BUCKET,
            Key=s3_key,
            Callback=ProgressLogger(filename),
        )

        print(f'[DONE] {filename}')

    print('\nAll files uploaded to bronze layer.')


class ProgressLogger:
    """Logs upload progress every 50MB."""

    def __init__(self, filename):
        self.filename = filename
        self._seen = 0

    def __call__(self, bytes_amount):
        self._seen += bytes_amount
        mb = self._seen / (1024 * 1024)
        if int(mb) % 50 == 0 and mb > 0:
            print(f'  {self.filename}: {mb:.0f}MB uploaded...')


if __name__ == '__main__':
    upload_raw_files()