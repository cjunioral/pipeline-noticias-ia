from datetime import datetime, timedelta
import os
import sys
from airflow import DAG
from airflow.operators.python import PythonOperator
import boto3

# Garante que o Airflow consiga enxergar a raiz mapeada no container
sys.path.append('/opt/airflow')

import importlib

# Importações limpas dos módulos usando importlib (para contornar os nomes de pastas iniciados por números)
rodar_scraper_g1 = importlib.import_module("01_bronze.scraper_g1").main
enviar_noticias_para_bronze_s3 = importlib.import_module("01_bronze.ingestao_noticias").enviar_noticias_para_bronze_s3
enriquecer_noticias_com_gemini = importlib.import_module("02_silver.processamento_ia").enriquecer_noticias_com_gemini
carregar_dados_na_gold = importlib.import_module("03_gold.carregamento_gold").carregar_dados_na_gold

default_args = {
    'owner': 'Cicero_Junior',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def garantir_bucket_noticias():
    endpoint_s3 = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
    bucket_name = "pipeline-noticias-ia-bucket"
    s3 = boto3.client('s3', endpoint_url=endpoint_s3, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    try:
        s3.create_bucket(Bucket=bucket_name)
        print(f"Bucket '{bucket_name}' verificado.")
    except Exception as e:
        print(f"Bucket já existente ou pronto: {e}")

with DAG(
    dag_id='pipeline_noticias_g1_ia_v1',
    default_args=default_args,
    description='Pipeline Medallion de Notícias do G1 RN processadas por IA',
    schedule_interval=None,
    catchup=False,
    tags=['g1', 'noticias', 'nlp', 'gemini']
) as dag:

    task_infra = PythonOperator(
        task_id='garantir_bucket_s3',
        python_callable=garantir_bucket_noticias
    )

    task_scraping = PythonOperator(
        task_id='executar_scraping_g1_rn',
        python_callable=rodar_scraper_g1
    )

    task_carga_bronze = PythonOperator(
        task_id='enviar_json_para_bronze_s3',
        python_callable=enviar_noticias_para_bronze_s3
    )

    task_processar_silver = PythonOperator(
        task_id='enriquecer_camada_silver_com_ia',
        python_callable=enriquecer_noticias_com_gemini
    )

    # <-- Nova task da Camada Gold criada
    task_carregar_gold = PythonOperator(
        task_id='carregar_dados_dw_gold',
        python_callable=carregar_dados_na_gold
    )

    # Fluxo de execução fim a fim atualizado com a Gold
    task_infra >> task_scraping >> task_carga_bronze >> task_processar_silver >> task_carregar_gold