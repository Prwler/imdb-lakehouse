import os
import boto3
import glob
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, round, floor

load_dotenv()

os.environ['HADOOP_HOME'] = os.getenv('HADOOP_HOME')
os.environ['PATH'] += r';C:\hadoop\bin'

SILVER_BUCKET = os.getenv('S3_SILVER_BUCKET')
GOLD_BUCKET = os.getenv('S3_GOLD_BUCKET')
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION')


def create_spark_session():
    return SparkSession.builder \
        .appName('gold-decade-trends') \
        .master('local[*]') \
        .getOrCreate()


def upload_to_s3(local_path, s3_prefix):
    s3 = boto3.client(
        's3',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION,
    )
    for file in glob.glob(f'{local_path}/**', recursive=True):
        if os.path.isfile(file):
            s3_key = f'{s3_prefix}/{os.path.relpath(file, local_path)}'.replace('\\', '/')
            print(f'  Uploading {file} → s3://{GOLD_BUCKET}/{s3_key}')
            s3.upload_file(file, GOLD_BUCKET, s3_key)


def run(spark):
    print('[gold_decade_trends] Reading silver tables...')

    titles = spark.read.parquet('data/silver/titles')
    ratings = spark.read.parquet('data/silver/ratings')

    joined = titles.join(ratings, on='tconst', how='inner')

    # Derive decade from startYear e.g. 1994 → 1990
    decade_trends = joined \
        .filter(col('startYear').isNotNull()) \
        .filter(col('startYear') >= 1900) \
        .filter(col('titleType') == 'movie') \
        .withColumn('decade', (floor(col('startYear') / 10) * 10).cast('integer')) \
        .groupBy('decade') \
        .agg(
            count('tconst').alias('movie_count'),
            round(avg('averageRating'), 2).alias('avg_rating'),
            round(avg('runtimeMinutes'), 1).alias('avg_runtime_mins'),
            round(avg('numVotes'), 0).alias('avg_votes'),
        ) \
        .filter(col('movie_count') >= 10) \
        .orderBy('decade')

    print(f'[gold_decade_trends] Decade count: {decade_trends.count()}')
    decade_trends.show(30, truncate=False)

    local_path = 'data/gold/decade_trends'
    os.makedirs(local_path, exist_ok=True)

    print(f'[gold_decade_trends] Writing locally to {local_path}...')
    decade_trends.write.mode('overwrite').parquet(local_path)

    print('[gold_decade_trends] Uploading to S3...')
    upload_to_s3(local_path, 'decade_trends')

    print('[gold_decade_trends] Done.')


if __name__ == '__main__':
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('ERROR')
    run(spark)
    spark.stop()