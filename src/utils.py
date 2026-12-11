import os

from pyspark.sql import SparkSession

# Os padrões batem com o docker-compose.yaml; variáveis de ambiente os substituem.
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")

# --- BUCKETS ---
BUCKET_RAW = "landing-zone"
BUCKET_SILVER = "processing-zone"

# --- BANCO DE DADOS (Postgres) ---
DB_URL = f"jdbc:postgresql://localhost:{os.getenv('POSTGRES_PORT', '5433')}/warehouse"
DB_USER = os.getenv("POSTGRES_USER", "admin")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "admin")
DB_DRIVER = "org.postgresql.Driver"


def get_spark_session(app_name):
    """
    Cria uma sessão Spark configurada para S3 (MinIO) e Postgres.
    Args:
        app_name (str): Nome da aplicação para os logs.
    """
    print(f"🔧 Iniciando Spark App: {app_name}")

    return (SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.540,org.postgresql:postgresql:42.6.0")

            # --- Configurações MinIO ---
            .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
            .config("spark.hadoop.fs.s3a.access.key", ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

            # --- Estabilidade ---
            .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
            .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
            .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
            .config("spark.hadoop.fs.s3a.socket.timeout", "5000")
            .config("spark.hadoop.fs.s3a.multipart.size", "104857600")
            .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")
            .config("spark.hadoop.fs.s3a.multipart.purge", "false")
            .getOrCreate())


# Leitura e gravação não capturam exceções de propósito: se algo falhar, o
# script termina com erro e o pipeline.py para.

def read_raw(spark, file_name):
    path = f"s3a://{BUCKET_RAW}/olist/{file_name}"
    print(f"--> Lendo {path}")
    return spark.read.csv(path, header=True, inferSchema=True)


def save_silver(df, name):
    path = f"s3a://{BUCKET_SILVER}/{name}"
    print(f"--> Salvando Parquet em {path}")
    df.write.mode("overwrite").parquet(path)


def jdbc_options(table):
    return {"url": DB_URL, "dbtable": table, "user": DB_USER, "password": DB_PASS, "driver": DB_DRIVER}


def save_warehouse(df, table):
    print(f"--> Escrevendo tabela '{table}' no Postgres")
    df.write.format("jdbc").options(**jdbc_options(table)).mode("overwrite").save()


def read_warehouse(spark, table):
    return spark.read.format("jdbc").options(**jdbc_options(table)).load()
