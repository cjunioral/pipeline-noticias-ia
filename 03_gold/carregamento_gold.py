import os
import json
import logging
import boto3
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def carregar_dados_na_gold():
    """Carrega os dados enriquecidos pela IA (Camada Silver) no Data Warehouse PostgreSQL.
    
    Implementa um Star Schema com:
    - gold.fato_noticias: Tabela fato central com métricas e classificações da IA
    - gold.dim_entidades: Dimensão de entidades citadas (pessoas, órgãos, empresas)
    - gold.dim_municipios: Dimensão geográfica (municípios do RN identificados pela IA)
    - gold.dim_eventos: Dimensão de tipos de evento (Acidente, Operação Policial, etc.)
    - gold.dim_topicos: Dimensão de tópicos/trending topics extraídos pela IA
    """
    # 1. Configurações de conexão
    endpoint_s3 = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
    bucket_name = "pipeline-noticias-ia-bucket"
    chave_silver = "silver/noticias_g1_enriquecidas.json"
    
    # Conexão com o banco analítico (PostgreSQL no Docker)
    conn_postgres = "postgresql://airflow:airflow@postgres_dw:5432/airflow"
    
    # 2. Baixar os dados enriquecidos da Camada Silver (S3)
    s3 = boto3.client('s3', endpoint_url=endpoint_s3, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    logger.info(f"📥 Coletando dados da Silver: s3://{bucket_name}/{chave_silver}")
    
    try:
        response = s3.get_object(Bucket=bucket_name, Key=chave_silver)
        noticias_silver = json.loads(response['Body'].read().decode('utf-8'))
    except Exception as e:
        logger.error(f"❌ Erro ao ler a camada Silver: {e}")
        raise e

    # 3. Conectar ao PostgreSQL e criar o Schema Gold
    logger.info("🔌 Conectando ao PostgreSQL Data Warehouse...")
    conn = psycopg2.connect(conn_postgres)
    cursor = conn.cursor()
    
    # Criação das tabelas relacionais analíticas (Star Schema expandido)
    cursor.execute("""
        CREATE SCHEMA IF NOT EXISTS gold;
        
        -- Tabela Fato: métricas e classificações centrais de cada notícia
        CREATE TABLE IF NOT EXISTS gold.fato_noticias (
            id_noticia BIGINT PRIMARY KEY,
            titulo_original TEXT,
            link_noticia TEXT,
            resumo_ia TEXT,
            sentimento VARCHAR(20),
            score_sentimento NUMERIC(4,2),
            categoria VARCHAR(100),
            tipo_evento VARCHAR(100),
            score_relevancia NUMERIC(4,2),
            data_processamento DATE
        );
        
        -- Dimensão: Entidades citadas (pessoas, órgãos, empresas)
        CREATE TABLE IF NOT EXISTS gold.dim_entidades (
            id_entidade SERIAL PRIMARY KEY,
            id_noticia BIGINT REFERENCES gold.fato_noticias(id_noticia),
            entidade_citada TEXT
        );
        
        -- Dimensão: Municípios identificados pela IA
        CREATE TABLE IF NOT EXISTS gold.dim_municipios (
            id_municipio SERIAL PRIMARY KEY,
            id_noticia BIGINT REFERENCES gold.fato_noticias(id_noticia),
            municipio TEXT
        );
        
        -- Dimensão: Tipos de evento
        CREATE TABLE IF NOT EXISTS gold.dim_eventos (
            id_evento SERIAL PRIMARY KEY,
            id_noticia BIGINT REFERENCES gold.fato_noticias(id_noticia),
            tipo_evento TEXT
        );
        
        -- Dimensão: Tópicos / Trending Topics
        CREATE TABLE IF NOT EXISTS gold.dim_topicos (
            id_topico SERIAL PRIMARY KEY,
            id_noticia BIGINT REFERENCES gold.fato_noticias(id_noticia),
            topico TEXT
        );
    """)
    conn.commit()

    # 4. Limpar dados antigos para simular carga diária limpa (Truncate)
    cursor.execute("TRUNCATE TABLE gold.dim_topicos;")
    cursor.execute("TRUNCATE TABLE gold.dim_eventos;")
    cursor.execute("TRUNCATE TABLE gold.dim_municipios;")
    cursor.execute("TRUNCATE TABLE gold.dim_entidades;")
    cursor.execute("TRUNCATE TABLE gold.fato_noticias CASCADE;")
    
    logger.info(f"🚀 Inserindo {len(noticias_silver)} registros processados pela IA na Gold...")
    
    dados_fato = []
    dados_entidades = []
    dados_municipios = []
    dados_eventos = []
    dados_topicos = []
    
    # 5. Prepara as tuplas para inserção em lote (batch insert)
    for n in noticias_silver:
        id_noticia = n['id_noticia']
        
        dados_fato.append((
            id_noticia,
            n['titulo_original'],
            n['link_noticia'],
            n.get('resumo_executivo', ''),
            n.get('sentimento', 'NEUTRO'),
            n.get('score_sentimento', 0.0),
            n.get('categoria_refinada', 'Geral'),
            n.get('tipo_evento', 'Outro'),
            n.get('score_relevancia', 0.0),
            n.get('data_processamento', datetime.now().strftime('%Y-%m-%d') if 'datetime' in dir() else '2026-01-01')
        ))
        
        for entidade in n.get('entidades_citadas', []):
            dados_entidades.append((id_noticia, entidade))
        
        for municipio in n.get('municipios_citados', []):
            dados_municipios.append((id_noticia, municipio))
        
        # Tipo de evento como dimensão separada (permite análise cruzada)
        tipo_evento = n.get('tipo_evento', 'Outro')
        dados_eventos.append((id_noticia, tipo_evento))
        
        for topico in n.get('topicos', []):
            dados_topicos.append((id_noticia, topico))
            
    # 6. Execução das inserções em lote
    execute_values(cursor, """
        INSERT INTO gold.fato_noticias 
        (id_noticia, titulo_original, link_noticia, resumo_ia, sentimento, 
         score_sentimento, categoria, tipo_evento, score_relevancia, data_processamento)
        VALUES %s
    """, dados_fato)
    
    if dados_entidades:
        execute_values(cursor, """
            INSERT INTO gold.dim_entidades (id_noticia, entidade_citada) VALUES %s
        """, dados_entidades)
    
    if dados_municipios:
        execute_values(cursor, """
            INSERT INTO gold.dim_municipios (id_noticia, municipio) VALUES %s
        """, dados_municipios)
    
    if dados_eventos:
        execute_values(cursor, """
            INSERT INTO gold.dim_eventos (id_noticia, tipo_evento) VALUES %s
        """, dados_eventos)
    
    if dados_topicos:
        execute_values(cursor, """
            INSERT INTO gold.dim_topicos (id_noticia, topico) VALUES %s
        """, dados_topicos)
        
    conn.commit()
    cursor.close()
    conn.close()
    
    logger.info(f"✅ Camada Gold carregada com sucesso!")
    logger.info(f"   📊 {len(dados_fato)} notícias | {len(dados_entidades)} entidades | {len(dados_municipios)} municípios | {len(dados_topicos)} tópicos")

if __name__ == "__main__":
    carregar_dados_na_gold()