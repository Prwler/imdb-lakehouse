import os
import boto3
import glob
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, explode, avg, count, round, sum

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
        .appName('gold-genre-performance') \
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
    print('[gold_genre_performance] Reading silver tables...')

    titles = spark.read.parquet('data/silver/titles')
    ratings = spark.read.parquet('data/silver/ratings')

    # Join titles with ratings
    joined = titles.join(ratings, on='tconst', how='inner')

    # Explode genres — "Action,Comedy" becomes two rows
    exploded = joined \
        .filter(col('genres').isNotNull()) \
        .withColumn('genre', explode(split(col('genres'), ',')))

    # Aggregate per genre
    genre_performance = exploded \
        .groupBy('genre') \
        .agg(
            count('tconst').alias('title_count'),
            round(avg('averageRating'), 2).alias('avg_rating'),
            round(avg('numVotes'), 0).alias('avg_votes'),
            round(sum('numVotes'), 0).alias('total_votes'),
        ) \
        .filter(col('title_count') >= 10) \
        .orderBy(col('avg_rating').desc())

    print(f'[gold_genre_performance] Genre count: {genre_performance.count()}')
    genre_performance.show(20, truncate=False)

    local_path = 'data/gold/genre_performance'
    os.makedirs(local_path, exist_ok=True)

    print(f'[gold_genre_performance] Writing locally to {local_path}...')
    genre_performance.write.mode('overwrite').parquet(local_path)

    print('[gold_genre_performance] Uploading to S3...')
    upload_to_s3(local_path, 'genre_performance')

    print('[gold_genre_performance] Done.')


if __name__ == '__main__':
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('ERROR')
    run(spark)
    spark.stop()