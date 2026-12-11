import boto3
import os
import logging
from botocore.exceptions import ClientError
from utils import MINIO_ENDPOINT, ACCESS_KEY, SECRET_KEY, BUCKET_RAW, BUCKET_SILVER

# --- Configurações ---
LOCAL_DATA_FOLDER = "./data/raw"
REQUIRED_FILES = [
    f"olist_{name}_dataset.csv"
    for name in ("orders", "order_items", "customers", "products", "sellers", "geolocation")
]

# Configuração de Logs
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def create_bucket_if_not_exists(s3_client, bucket_name):
    """Cria o bucket se ele não existir."""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        logging.info(f"Bucket '{bucket_name}' já existe.")
    except ClientError:
        logging.info(f"Criando bucket '{bucket_name}'...")
        s3_client.create_bucket(Bucket=bucket_name)

def upload_files(s3_client, bucket_name, local_folder):
    """Percorre a pasta local e sobe arquivos .csv para o MinIO."""
    missing = [f for f in REQUIRED_FILES if not os.path.isfile(os.path.join(local_folder, f))]
    if missing:
        raise FileNotFoundError(f"Faltam arquivos em {local_folder}: {', '.join(missing)}")

    files = [f for f in os.listdir(local_folder) if f.endswith('.csv')]
    
    logging.info(f"Encontrados {len(files)} arquivos. Iniciando upload...")

    for file_name in files:
        local_path = os.path.join(local_folder, file_name)
        s3_path = f"olist/{file_name}"

        logging.info(f"Enviando: {file_name} -> s3://{bucket_name}/{s3_path}")
        s3_client.upload_file(local_path, bucket_name, s3_path)

    logging.info("Processo finalizado!")

def main():
    # 1. Criar o Cliente S3 (Conectando no MinIO)
    s3_client = boto3.client(
        's3',
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        endpoint_url=MINIO_ENDPOINT
    )

    # 2. Garantir que os Buckets existem
    create_bucket_if_not_exists(s3_client, BUCKET_RAW)
    create_bucket_if_not_exists(s3_client, BUCKET_SILVER)

    # 3. Fazer o Upload
    upload_files(s3_client, BUCKET_RAW, LOCAL_DATA_FOLDER)

if __name__ == "__main__":
    main()