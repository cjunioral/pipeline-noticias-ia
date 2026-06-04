import os
import json
import logging
import hashlib
import requests
from bs4 import BeautifulSoup
from pathlib import Path
from datetime import datetime

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Feed RSS oficial do G1 Rio Grande do Norte
# Retorna as notícias mais recentes em formato XML estruturado,
# eliminando a necessidade de simular o botão "Mostrar mais" (JavaScript/AJAX).
URL_RSS_G1_RN = "https://g1.globo.com/dynamo/rn/rio-grande-do-norte/rss2.xml"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
}

# Número máximo de notícias a serem coletadas por execução do pipeline.
# Mantemos um volume controlado para otimizar o consumo da API do Gemini.
MAX_NOTICIAS = 5


def _gerar_id_noticia(link: str) -> int:
    """Gera um ID numérico determinístico a partir do link da notícia.
    
    Usa hashing MD5 para garantir que a mesma notícia sempre receba o mesmo ID,
    evitando duplicatas mesmo em execuções diferentes do pipeline.
    """
    hash_hex = hashlib.md5(link.encode('utf-8')).hexdigest()
    return int(hash_hex[:12], 16)


def raspar_ultimas_noticias() -> list[dict]:
    """Coleta as últimas notícias do G1 RN via feed RSS oficial.
    
    Retorna uma lista de dicionários com a estrutura padrão da Camada Bronze.
    """
    logger.info(f"📡 Conectando ao feed RSS do G1 Rio Grande do Norte...")
    
    try:
        response = requests.get(URL_RSS_G1_RN, headers=HEADERS, timeout=15)
        response.raise_for_status()
        
        # Parsing do XML com BeautifulSoup no modo 'xml' (requer lxml)
        soup = BeautifulSoup(response.content, 'xml')
        
        # Cada notícia no RSS fica dentro de uma tag <item>
        items = soup.find_all('item')
        logger.info(f"✓ Localizadas {len(items)} notícias no feed RSS.")
        
        noticias_coletadas = []
        
        for item in items[:MAX_NOTICIAS]:
            titulo = item.find('title')
            link = item.find('link')
            descricao = item.find('description')
            
            if not titulo or not link:
                continue
            
            titulo_texto = titulo.get_text(strip=True)
            link_texto = link.get_text(strip=True)
            
            # A descrição do RSS pode conter tags HTML internas — limpamos aqui
            if descricao:
                desc_soup = BeautifulSoup(descricao.get_text(), 'html.parser')
                resumo_texto = desc_soup.get_text(strip=True)
            else:
                resumo_texto = "Sem resumo disponível."
            
            noticias_coletadas.append({
                "id_noticia": _gerar_id_noticia(link_texto),
                "titulo_original": titulo_texto,
                "link_noticia": link_texto,
                "resumo_bruto": resumo_texto,
                "data_extracao": datetime.today()
            })
        
        logger.info(f"📰 {len(noticias_coletadas)} notícias coletadas com sucesso do RSS.")
        return noticias_coletadas

    except Exception as e:
        logger.error(f"❌ Erro ao raspar o feed RSS do G1: {e}")
        return []


def main():
    # Pasta compartilhada com o container do Airflow
    output_dir = Path(__file__).parent.parent / "downloads_propai_raw"
    output_dir.mkdir(parents=True, exist_ok=True)
    
    dados_noticias = raspar_ultimas_noticias()
    
    if not dados_noticias:
        logger.warning("Nenhuma notícia extraída.")
        return
        
    arquivo_bronze = output_dir / "noticias_g1_raw.json"
    with open(arquivo_bronze, "w", encoding="utf-8") as f:
        json.dump(
            dados_noticias, 
            f, 
            ensure_ascii=False, 
            indent=4, 
            default=lambda o: o.strftime("%Y-%m-%d") if isinstance(o, datetime) else str(o)
        )
        
    logger.info(f"💾 Camada Bronze local criada com {len(dados_noticias)} registros: {arquivo_bronze.resolve()}")

if __name__ == "__main__":
    main()