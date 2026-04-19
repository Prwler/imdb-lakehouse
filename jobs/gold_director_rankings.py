import os
import boto3
import glob
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, round
from pyspark.sql.window import Window
from pyspark.sql.functions import rank

load_dotenv()

os.environ['HADOOP_HOME'] = os.getenv('HADOOP_HOME')
os.environ['PATH'] += r';C:\hadoop\bin'

GOLD_BUCKET = os.getenv('S3_GOLD_BUCKET')
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION')


def create_spark_session():
    return SparkSession.builder \
        .appName('gold-director-rankings') \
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
    print('[gold_director_rankings] Reading silver tables...')

    titles = spark.read.parquet('data/silver/titles')
    ratings = spark.read.parquet('data/silver/ratings')
    crew = spark.read.parquet('data/silver/crew')

    # Join titles with ratings, then with crew
    joined = titles \
        .filter(col('titleType') == 'movie') \
        .join(ratings, on='tconst', how='inner') \
        .join(crew, on='tconst', how='inner')

    # Aggregate per director
    director_stats = joined \
        .groupBy('nconst', 'primaryName') \
        .agg(
            count('tconst').alias('movie_count'),
            round(avg('averageRating'), 2).alias('avg_rating'),
            round(avg('numVotes'), 0).alias('avg_votes'),
        ) \
        .filter(col('movie_count') >= 5)

    # Rank directors by avg_rating using window function
    window = Window.orderBy(col('avg_rating').desc())

    director_rankings = director_stats \
        .withColumn('rank', rank().over(window)) \
        .orderBy('rank')

    print(f'[gold_director_rankings] Qualified directors: {director_rankings.count()}')
    director_rankings.show(20, truncate=False)

    local_path = 'data/gold/director_rankings'
    os.makedirs(local_path, exist_ok=True)

    print(f'[gold_director_rankings] Writing locally to {local_path}...')
    director_rankings.write.mode('overwrite').parquet(local_path)

    print('[gold_director_rankings] Uploading to S3...')
    upload_to_s3(local_path, 'director_rankings')

    print('[gold_director_rankings] Done.')


if __name__ == '__main__':
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('ERROR')
    run(spark)
    spark.stop()