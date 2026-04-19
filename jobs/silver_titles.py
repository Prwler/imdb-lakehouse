import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract
from pyspark.sql.types import *
import boto3
import glob

load_dotenv()

os.environ['HADOOP_HOME'] = os.getenv('HADOOP_HOME')
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
SILVER_BUCKET = os.getenv('S3_SILVER_BUCKET')
AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')


def create_spark_session():
    return SparkSession.builder \
        .appName('silver-titles') \
        .master('local[*]') \
        .config('spark.jars', 'jars/hadoop-aws-3.3.6.jar,jars/aws-java-sdk-bundle-1.12.262.jar') \
        .config('spark.hadoop.fs.s3a.access.key', AWS_ACCESS_KEY_ID) \
        .config('spark.hadoop.fs.s3a.secret.key', AWS_SECRET_ACCESS_KEY) \
        .config('spark.hadoop.fs.s3a.endpoint', 's3.amazonaws.com') \
        .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem') \
        .getOrCreate()


def run(spark):
    spark.catalog.clearCache()
    print('[silver_titles] Reading raw titles...')

    # Read raw TSV (keep everything as string to prevent parse errors)
    df = spark.read \
        .option('sep', '\t') \
        .option('header', 'true') \
        .option('nullValue', '\\N') \
        .option('mode', 'PERMISSIVE') \
        .option('inferSchema', 'false') \
        .csv('data/raw/title.basics.tsv.gz')
        
    df.filter(col("runtimeMinutes").rlike("60s")).show(10, False)

    # Extract numeric runtime safely (handles values like "60s", "90 min")
    df = df.withColumn(
        "runtimeMinutes",
        regexp_extract(col("runtimeMinutes"), r"^\d+", 0)
    )

    # Remove rows where runtime couldn't be extracted
    df = df.filter(col("runtimeMinutes") != "")

    # Cast runtime to integer
    df = df.withColumn("runtimeMinutes", col("runtimeMinutes").cast("integer"))

    # Remove clearly corrupted runtimes (e.g. millions of minutes)
    df = df.filter(col("runtimeMinutes") < 600)

    print(f'[silver_titles] Raw row count: {df.count()}')

    cleaned = df \
        .filter(col('titleType').isin('movie', 'tvSeries', 'tvMovie', 'short')) \
        .drop('endYear') \
        .withColumn('startYear', col('startYear').cast('integer')) \
        .withColumn('isAdult', col('isAdult').cast('boolean')) \
        .filter(col('primaryTitle').isNotNull()) \
        .filter(col('startYear').isNotNull())

    print(f'[silver_titles] Cleaned row count: {cleaned.count()}')
    cleaned.printSchema()

    # Force full materialization before writing to S3
    cleaned = cleaned.cache()
    cleaned.count()  # triggers the cache
    
    # Write locally first
    local_path = 'data/silver/titles'
    print(f'[silver_titles] Writing locally to {local_path}...')

    cleaned.write \
        .mode('overwrite') \
        .parquet(local_path)

    print('[silver_titles] Local write done. Uploading to S3...')

    # Upload to S3 using boto3
    s3 = boto3.client(
        's3',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=os.getenv('AWS_REGION'),
    )

    for file in glob.glob(f'{local_path}/**', recursive=True):
        if os.path.isfile(file):
            s3_key = f'titles/{os.path.relpath(file, local_path)}'.replace('\\', '/')
            print(f'  Uploading {file} → s3://{SILVER_BUCKET}/{s3_key}')
            s3.upload_file(file, SILVER_BUCKET, s3_key)

    print('[silver_titles] Done.')


if __name__ == '__main__':
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('ERROR')
    run(spark)
    spark.stop()