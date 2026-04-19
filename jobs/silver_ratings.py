import glob
import os
import boto3
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

load_dotenv()

SILVER_BUCKET = os.getenv('S3_SILVER_BUCKET')
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')

def create_spark_session():
    return SparkSession.builder \
        .appName('silver-ratings') \
        .master('local[*]') \
        .config('spark.hadoop.fs.s3a.access.key', AWS_ACCESS_KEY_ID) \
        .config('spark.hadoop.fs.s3a.secret.key', AWS_SECRET_ACCESS_KEY) \
        .config('spark.hadoop.fs.s3a.endpoint', 's3.amazonaws.com') \
        .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem') \
        .getOrCreate()

def run(spark):
    print('[silver_ratings] Reading raw ratings...')

    df = spark.read.csv(
        'data/raw/title.ratings.tsv.gz',
        sep='\t',
        header=True,
        nullValue='\\N',
    )

    print(f'[silver_ratings] Raw row count: {df.count()}')

    cleaned = df \
        .withColumn('averageRating', col('averageRating').cast('float')) \
        .withColumn('numVotes', col('numVotes').cast('integer')) \
        .filter(col('averageRating').isNotNull()) \
        .filter(col('numVotes').isNotNull()) \
        .filter(col('numVotes') >= 10)

    local_path = 'data/silver/ratings'
    
    print(f'[silver_ratings] Writing locally to {local_path}...')

    cleaned.write \
        .mode('overwrite') \
        .parquet(local_path)

    print('[silver_ratings] Local write done. Uploading to S3...')

    s3 = boto3.client(
        's3',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=os.getenv('AWS_REGION'),
    )

    for file in glob.glob(f'{local_path}/**', recursive=True):
        if os.path.isfile(file):
            s3_key = f'ratings/{os.path.relpath(file, local_path)}'.replace('\\', '/')
            print(f'  Uploading {file} → s3://{SILVER_BUCKET}/{s3_key}')
            s3.upload_file(file, SILVER_BUCKET, s3_key)

    print('[silver_ratings] Done.')

if __name__ == '__main__':
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('ERROR')
    run(spark)
    spark.stop()