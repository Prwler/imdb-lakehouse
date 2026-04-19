# IMDb Data Lakehouse

A production-style data lakehouse built on **PySpark**, **AWS S3**, and **AWS Athena** using the IMDb public dataset. The project demonstrates core Data Engineering patterns including multi-layer lakehouse architecture, large-scale data transformation, and analytical querying.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Transformation | PySpark (local) |
| Storage | AWS S3 |
| Query Engine | AWS Athena |
| File Format | Parquet (Snappy compressed) |
| Language | Python 3.x |

---

## Architecture Overview

```
IMDb Public Dataset (TSV.GZ files)
            │
            ▼
┌─────────────────────────┐
│     Bronze Layer (S3)   │  Raw files, unmodified
│  raw/title.basics       │
│  raw/title.ratings      │
│  raw/title.crew         │
│  raw/name.basics        │
└────────────┬────────────┘
             │  PySpark cleaning jobs
             ▼
┌─────────────────────────┐
│     Silver Layer (S3)   │  Cleaned, typed, filtered
│  titles/                │
│  ratings/               │
│  crew/                  │
└────────────┬────────────┘
             │  PySpark transformation jobs
             ▼
┌─────────────────────────┐
│      Gold Layer (S3)    │  Business-ready aggregates
│  genre_performance/     │
│  decade_trends/         │
│  director_rankings/     │
└────────────┬────────────┘
             │
             ▼
┌─────────────────────────┐
│       AWS Athena        │  SQL queries over gold layer
│  imdb_lakehouse DB      │
└─────────────────────────┘
```

---

## Dataset

All files are freely available from [IMDb Datasets](https://datasets.imdbws.com/):

| File | Contents | Raw Size |
|---|---|---|
| `title.basics.tsv.gz` | Movie titles, genres, year, runtime | ~700MB |
| `title.ratings.tsv.gz` | Avg rating + vote count per title | ~25MB |
| `title.crew.tsv.gz` | Director and writer IDs per title | ~270MB |
| `name.basics.tsv.gz` | Person names and roles | ~750MB |

---

## Getting Started

### Prerequisites
- Python 3.x
- Java 17 (PySpark requires Java 11 or 17 — Java 18+ is not supported)
- AWS account with S3 and Athena access

### Installation

```bash
git clone https://github.com/your-username/imdb-lakehouse
cd imdb-lakehouse
py -m pip install pyspark boto3 jupyter python-dotenv
```

### Hadoop Setup (Windows only)

Download `winutils.exe` and `hadoop.dll` for Hadoop 3.3.6 from:
```
https://github.com/cdarlint/winutils/tree/master/hadoop-3.3.6/bin
```

Place both files in `C:\hadoop\bin\` and set `HADOOP_HOME=C:\hadoop` in your `.env`.

### S3 Jars

Download these two jars and place them in the `jars/` folder:
```
https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.6/hadoop-aws-3.3.6.jar
https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
```

### Environment Variables

Copy `.env.example` to `.env` and fill in your values:

```bash
cp .env.example .env
```

```env
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
AWS_REGION=us-east-1
S3_BRONZE_BUCKET=imdb-bronze-yourname
S3_SILVER_BUCKET=imdb-silver-yourname
S3_GOLD_BUCKET=imdb-gold-yourname
HADOOP_HOME=C:\hadoop
JAVA_HOME=C:\Program Files\Java\jdk-17.x.x
```

### S3 Buckets

Create three S3 buckets (names must be globally unique):
- `imdb-bronze-yourname`
- `imdb-silver-yourname`
- `imdb-gold-yourname`

### Download IMDb Data

Download the four TSV files from `https://datasets.imdbws.com/` and place them in `data/raw/`.

---

## Running the Pipeline

Run each job in order:

```bash
# 1. Upload raw files to bronze S3 bucket
py jobs/bronze_upload.py

# 2. Silver layer — clean and type each table
py jobs/silver_titles.py
py jobs/silver_ratings.py
py jobs/silver_crew.py

# 3. Gold layer — build analytical marts
py jobs/gold_genre_performance.py
py jobs/gold_decade_trends.py
py jobs/gold_director_rankings.py
```

---

## Athena Setup

1. Open AWS Athena and set the query results location to `s3://imdb-gold-yourname/athena-results/`
2. Run the table creation scripts in `athena/queries.sql`
3. Select `imdb_lakehouse` as the database and run the analytical queries

---

## Key Design Decisions

### 1. Multi-layer Lakehouse (Bronze / Silver / Gold)

Each layer serves a distinct purpose and is stored separately in S3:

- **Bronze** — raw source data, never modified. Acts as a replayable source of truth. If a silver job has a bug, you reprocess from bronze without re-downloading.
- **Silver** — cleaned and typed. Handles IMDb-specific quirks like `\N` null placeholders, dirty runtime values, and comma-separated genre strings. Filtered to relevant title types only.
- **Gold** — business-ready aggregates. Never queried directly by downstream — only the gold layer is exposed to Athena. This keeps analytical queries fast and cheap.

### 2. Parquet + Snappy Compression

Silver and gold layers are stored as Parquet instead of CSV. Parquet is a columnar format that:
- Compresses significantly better than CSV (the ratings table goes from ~25MB to ~3MB)
- Allows Athena to scan only the columns needed for a query
- Reduces Athena costs since billing is per byte scanned

### 3. Handling Dirty Data

The IMDb dataset contains several real-world data quality issues handled in the silver layer:
- `\N` used as null placeholder — handled via `nullValue='\\N'` at read time
- Non-numeric runtime values like `"60s"` — handled via `regexp_extract` before casting
- Multi-value genre strings like `"Action,Comedy,Drama"` — exploded into individual rows in the gold layer using PySpark's `explode()` and `split()`

### 4. Window Functions in the Gold Layer

The `gold_director_rankings.py` job uses PySpark's `Window` function to rank directors by average rating — equivalent to SQL's `RANK() OVER (ORDER BY avg_rating DESC)`. This is a core analytical pattern that maps directly to how ranking and trend queries are written in production data warehouses.

### 5. Minimum Vote Threshold

Directors are required to have directed at least 5 films to appear in the rankings. Similarly, ratings with fewer than 10 votes are filtered out in the silver layer. This prevents obscure titles with artificially high ratings from dominating the results — a common data quality consideration in user-generated rating datasets.

---

## Analytical Insights

### Genre Performance
- **Documentary** and **Biography** have the highest avg ratings (7.07 and 6.94)
- **Horror** and **Thriller** rank lowest (5.43 and 5.77)
- **Drama** has the most titles (206K) and highest total votes (762M)

### Decade Trends
- Movie production has grown dramatically — the 2010s account for **28% of all rated movies**
- Runtime has been remarkably stable at **93-98 minutes** since the 1950s
- Avg votes per movie peaked in the 1990s-2000s and are declining for recent decades as votes accumulate over time

### Director Rankings
- With a minimum of 1,000 avg votes, **Christopher Nolan** (rank 69, 1.5M avg votes) and **Hayao Miyazaki** (rank 152, 251K avg votes) appear as highly recognisable names
- Lower vote thresholds surface high-quality but lesser-known directors from non-English cinema

---

## Project Structure

```
imdb-lakehouse/
├── data/
│   ├── raw/               # downloaded IMDb TSV files (gitignored)
│   ├── silver/            # local parquet files before S3 upload (gitignored)
│   └── gold/              # local parquet files before S3 upload (gitignored)
├── notebooks/
│   └── exploration.ipynb  # initial data exploration
├── jobs/
│   ├── bronze_upload.py
│   ├── silver_titles.py
│   ├── silver_ratings.py
│   ├── silver_crew.py
│   ├── gold_genre_performance.py
│   ├── gold_decade_trends.py
│   └── gold_director_rankings.py
├── athena/
│   └── queries.sql
├── jars/                  # hadoop-aws and aws-java-sdk jars (gitignored)
├── .env.example
├── .gitignore
└── README.md
```