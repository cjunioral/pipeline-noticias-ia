import os
import json
import time
import logging
import boto3
from datetime import datetime
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# ===========================================================================
#  Schema de Saída Estruturada — Contrato de dados entre o Gemini e o pipeline
# ===========================================================================
# O Gemini retorna EXATAMENTE este formato JSON graças ao modo structured output.
# Cada campo alimenta tabelas específicas da Camada Gold (Star Schema).

class AnaliseNoticia(BaseModel):
    resumo_executivo: str = Field(
        description="Resumo jornalístico e direto da notícia em até 3 frases curtas."
    )
    sentimento: str = Field(
        description="Tom geral da notícia: POSITIVO, NEUTRO ou NEGATIVO."
    )
    score_sentimento: float = Field(
        description="Score numérico de -1.0 (muito negativo) a 1.0 (muito positivo)."
    )
    entidades_citadas: list[str] = Field(
        description="Lista de nomes próprios reais citados: pessoas, empresas, órgãos públicos. NÃO incluir verbos, adjetivos ou palavras comuns."
    )
    categoria_refinada: str = Field(
        description="Categoria principal da notícia. Escolha UMA entre: Segurança Pública, Política, Saúde, Educação, Economia, Cultura e Lazer, Mobilidade Urbana, Esportes, Meio Ambiente, Clima e Tempo, Infraestrutura e Obras, Tecnologia, Justiça, Geral."
    )
    municipios_citados: list[str] = Field(
        description="Municípios ou cidades do RN e região mencionados na notícia. Se nenhum for identificável, retornar lista vazia."
    )
    tipo_evento: str = Field(
        description="Tipo de evento ou acontecimento. Escolha UM entre: Acidente, Operação Policial, Concurso, Evento Cultural, Evento Climático, Inauguração, Protesto, Decisão Judicial, Licitação, Competição Esportiva, Campanha de Saúde, Crime, Incêndio, Greve, Outro."
    )
    topicos: list[str] = Field(
        description="De 3 a 5 palavras-chave ou tópicos centrais que resumem a notícia."
    )
    score_relevancia: float = Field(
        description="Score de relevância de 0.0 a 10.0, baseado no impacto social, alcance estadual e quantidade de pessoas potencialmente afetadas."
    )


# ===========================================================================
#  Prompt de Análise — Instruções para a IA
# ===========================================================================

PROMPT_TEMPLATE = """Você é um analista de dados jornalístico especializado em notícias do Rio Grande do Norte (Brasil).
Analise a notícia abaixo e retorne EXCLUSIVAMENTE um JSON válido seguindo o schema fornecido.

REGRAS IMPORTANTES:
1. Em "entidades_citadas", inclua SOMENTE nomes próprios reais (pessoas, empresas, órgãos públicos, instituições). NUNCA inclua verbos, adjetivos, substantivos comuns ou palavras genéricas.
2. Em "municipios_citados", inclua apenas municípios ou cidades reais do RN ou estados vizinhos que sejam explicitamente mencionados no texto. Se nenhum for citado, retorne uma lista vazia.
3. O "score_sentimento" deve refletir o tom emocional: -1.0 = muito negativo, 0.0 = neutro, 1.0 = muito positivo.
4. O "score_relevancia" deve considerar: impacto social, alcance estadual, urgência e quantidade de pessoas afetadas. Uma notícia de crime local = 3-5; operação interestadual = 6-8; desastre natural = 8-10.
5. Em "topicos", extraia de 3 a 5 palavras-chave que representem os assuntos centrais.
6. O "resumo_executivo" deve ser escrito em português formal e conter no máximo 3 frases.

Título: {titulo}
Resumo do portal: {resumo}"""


# ===========================================================================
#  Configurações de Rate Limiting
# ===========================================================================
# O tier gratuito do Gemini permite 15 requisições por minuto.
# Aumentamos o intervalo para 8 segundos para evitar bloqueios de Rate Limit (ResourceExhausted).
INTERVALO_ENTRE_CHAMADAS = 8  # segundos
MAX_TENTATIVAS = 3  # tentativas por notícia em caso de erro


def enriquecer_noticias_com_gemini():
    """Função principal da Camada Silver.
    
    Lê o JSON bruto da Bronze (S3), envia cada notícia para o Gemini 2.0 Flash
    analisar via structured output, e salva o resultado enriquecido de volta no S3.
    """
    # 1. Configurações de endpoints e caminhos do Data Lake
    endpoint_s3 = os.getenv("AWS_ENDPOINT_URL", "http://localstack:4566")
    bucket_name = "pipeline-noticias-ia-bucket"
    chave_bronze = "bronze/noticias_g1_raw.json"
    chave_silver = "silver/noticias_g1_enriquecidas.json"
    
    # 2. Inicialização do cliente S3 (LocalStack)
    s3 = boto3.client(
        's3',
        endpoint_url=endpoint_s3,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1"
    )
    
    # 3. Inicialização do cliente Gemini
    api_key = os.getenv("GEMINI_API_KEY")
    
    if not api_key:
        raise EnvironmentError(
            "❌ GEMINI_API_KEY não configurada. "
            "Obtenha uma chave gratuita em https://aistudio.google.com/apikey "
            "e configure no arquivo .env na raiz do projeto."
        )
    
    try:
        client = genai.Client(api_key=api_key)
        logger.info("✅ Cliente Gemini inicializado com sucesso.")
    except Exception as e:
        raise ConnectionError(f"❌ Erro ao inicializar o cliente Gemini: {e}")
    
    # 4. Ingestão do JSON bruto da Camada Bronze
    logger.info(f"📥 Baixando dados brutos da Camada Bronze: s3://{bucket_name}/{chave_bronze}")
    try:
        response = s3.get_object(Bucket=bucket_name, Key=chave_bronze)
        noticias = json.loads(response['Body'].read().decode('utf-8'))
    except Exception as e:
        logger.error(f"❌ Falha ao ler a camada Bronze no S3: {e}")
        raise e
        
    logger.info(f"🧠 Iniciando enriquecimento de {len(noticias)} notícias com Gemini 2.0 Flash...")
    noticias_enriquecidas = []
    erros = 0
    
    # 5. Loop de enriquecimento via IA
    for idx, noticia in enumerate(noticias):
        titulo = noticia['titulo_original']
        resumo = noticia.get('resumo_bruto', 'Sem resumo disponível.')
        
        logger.info(f"[{idx+1}/{len(noticias)}] 🔍 Analisando: {titulo}")
        
        prompt = PROMPT_TEMPLATE.format(titulo=titulo, resumo=resumo)
        dados_ia = None
        
        for tentativa in range(1, MAX_TENTATIVAS + 1):
            try:
                # Chamada ao Gemini com structured output (resposta JSON tipada)
                response_ia = client.models.generate_content(
                    model='gemini-3.5-flash',
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        response_schema=AnaliseNoticia,
                        temperature=0.2
                    ),
                )
                dados_ia = json.loads(response_ia.text)
                logger.info(f"    ✅ Categoria: {dados_ia.get('categoria_refinada')} | Sentimento: {dados_ia.get('sentimento')} | Relevância: {dados_ia.get('score_relevancia')}")
                break  # Sucesso, sai do loop de tentativas
                
            except Exception as e:
                logger.warning(f"    ⚠️ Tentativa {tentativa}/{MAX_TENTATIVAS} falhou: {e}")
                if tentativa < MAX_TENTATIVAS:
                    logger.info("    ⏳ Aguardando 35 segundos antes de tentar novamente (Rate Limit)...")
                    time.sleep(35)
                else:
                    logger.error(f"    ❌ Notícia descartada após {MAX_TENTATIVAS} tentativas.")
                    erros += 1
        
        if dados_ia:
            # União dos metadados da Bronze com o enriquecimento analítico da Silver
            noticia_silver = {
                **noticia, 
                **dados_ia, 
                "data_processamento": datetime.now().strftime("%Y-%m-%d")
            }
            noticias_enriquecidas.append(noticia_silver)
        
        # Rate limiting: aguarda entre chamadas para respeitar o limite da API
        if idx < len(noticias) - 1:
            time.sleep(INTERVALO_ENTRE_CHAMADAS)
    
    # 6. Escrita do payload consolidado na Camada Silver do S3
    if noticias_enriquecidas:
        logger.info(f"⬆️ Salvando {len(noticias_enriquecidas)} notícias enriquecidas na Camada Silver...")
        json_silver = json.dumps(noticias_enriquecidas, ensure_ascii=False, indent=4)
        
        s3.put_object(
            Bucket=bucket_name,
            Key=chave_silver,
            Body=json_silver.encode('utf-8')
        )
        logger.info(f"✅ Camada Silver consolidada com sucesso: s3://{bucket_name}/{chave_silver}")
        
        if erros > 0:
            logger.warning(f"⚠️ {erros} notícia(s) não puderam ser processadas pela IA.")
    else:
        logger.error("❌ Nenhuma notícia pôde ser enriquecida. Verifique a chave da API e a conexão.")


if __name__ == "__main__":
    enriquecer_noticias_com_gemini()