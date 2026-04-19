import glob
import os
import boto3
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, explode

load_dotenv()

SILVER_BUCKET = os.getenv('S3_SILVER_BUCKET')
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')

def create_spark_session():
    return SparkSession.builder \
        .appName('silver-crew') \
        .master('local[*]') \
        .config('spark.hadoop.fs.s3a.access.key', AWS_ACCESS_KEY_ID) \
        .config('spark.hadoop.fs.s3a.secret.key', AWS_SECRET_ACCESS_KEY) \
        .config('spark.hadoop.fs.s3a.endpoint', 's3.amazonaws.com') \
        .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem') \
        .getOrCreate()

def run(spark):
    print('[silver_crew] Reading raw crew and names...')

    crew = spark.read.csv(
        'data/raw/title.crew.tsv.gz',
        sep='\t',
        header=True,
        nullValue='\\N',
    )

    names = spark.read.csv(
        'data/raw/name.basics.tsv.gz',
        sep='\t',
        header=True,
        nullValue='\\N',
    )

    print(f'[silver_crew] Raw crew row count: {crew.count()}')
    print(f'[silver_crew] Raw names row count: {names.count()}')

    # directors column contains comma-separated nconst IDs
    # explode turns "nm0000001,nm0000002" into two rows
    directors = crew \
        .filter(col('directors').isNotNull()) \
        .withColumn('nconst', explode(split(col('directors'), ','))) \
        .select('tconst', 'nconst')

    # Keep only name and birth year from names table
    people = names.select(
        col('nconst'),
        col('primaryName'),
        col('birthYear').cast('integer'),
    ).filter(col('primaryName').isNotNull())

    # Join to resolve director names
    resolved = directors.join(people, on='nconst', how='inner')

    print(f'[silver_crew] Resolved directors row count: {resolved.count()}')
    resolved.printSchema()

    local_path = 'data/silver/crew'
    
    print(f'[silver_crew] Writing locally to {local_path}...')

    resolved.write \
        .mode('overwrite') \
        .parquet(local_path)

    print('[silver_crew] Local write done. Uploading to S3...')

    s3 = boto3.client(
        's3',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=os.getenv('AWS_REGION'),
    )

    for file in glob.glob(f'{local_path}/**', recursive=True):
        if os.path.isfile(file):
            s3_key = f'crew/{os.path.relpath(file, local_path)}'.replace('\\', '/')
            print(f'  Uploading {file} → s3://{SILVER_BUCKET}/{s3_key}')
            s3.upload_file(file, SILVER_BUCKET, s3_key)

    print('[silver_crew] Done.')

if __name__ == '__main__':
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('ERROR')
    run(spark)
    spark.stop()