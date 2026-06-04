import os
import logging
import boto3
from pathlib import Path

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def enviar_noticias_para_bronze_s3():
    caminho_local_json = Path("/opt/airflow/downloads_propai_raw/noticias_g1_raw.json")
    nome_bucket = "pipeline-noticias-ia-bucket"
    chave_s3_bronze = "bronze/noticias_g1_raw.json"
    
    endpoint_s3 = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
    
    if not caminho_local_json.exists():
        raise FileNotFoundError(f"❌ JSON de notícias não encontrado em {caminho_local_json}")
        
    s3 = boto3.client('s3', endpoint_url=endpoint_s3, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    
    try:
        s3.upload_file(Filename=str(caminho_local_json), Bucket=nome_bucket, Key=chave_s3_bronze)
        logger.info(f"✅ Camada Bronze de Notícias alimentada com sucesso no S3: s3://{nome_bucket}/{chave_s3_bronze}")
    except Exception as e:
        logger.error(f"❌ Erro no upload para o S3: {e}")
        raise e