<p align="center">
  <h1 align="center">📰 Pipeline de Notícias com IA — Arquitetura Medalhão</h1>
  <p align="center">
    <strong>Extração, Enriquecimento por IA Generativa e Modelagem Dimensional de Notícias do G1 RN</strong>
  </p>
  <p align="center">
    <img src="https://img.shields.io/badge/Python-3.10-blue?logo=python&logoColor=white" alt="Python">
    <img src="https://img.shields.io/badge/Gemini_3.5_Flash-IA_Generativa-orange?logo=google&logoColor=white" alt="Gemini">
    <img src="https://img.shields.io/badge/Apache_Airflow-2.8-teal?logo=apacheairflow&logoColor=white" alt="Airflow">
    <img src="https://img.shields.io/badge/PostgreSQL-15-blue?logo=postgresql&logoColor=white" alt="PostgreSQL">
    <img src="https://img.shields.io/badge/Docker-Compose-blue?logo=docker&logoColor=white" alt="Docker">
    <img src="https://img.shields.io/badge/AWS_S3-LocalStack-yellow?logo=amazonaws&logoColor=white" alt="LocalStack">
  </p>
</p>

---

## 📋 Sobre o Projeto

Este projeto implementa um **pipeline de dados completo** que extrai notícias em tempo real do portal [G1 Rio Grande do Norte](https://g1.globo.com/rn/rio-grande-do-norte/), enriquece cada notícia com **Inteligência Artificial Generativa (Google Gemini 3.5 Flash)** para extrair sentimentos, categorias, entidades, municípios, tipos de evento e tópicos relevantes, e armazena tudo em um **Data Warehouse dimensional** (PostgreSQL) pronto para dashboards e análises.

### O que a IA faz com cada notícia?

| Campo | Descrição | Exemplo |
|---|---|---|
| **Resumo Executivo** | Resumo jornalístico em até 3 frases | *"A Polícia Federal deflagrou operação..."* |
| **Sentimento** | Classificação emocional | `POSITIVO`, `NEUTRO`, `NEGATIVO` |
| **Score de Sentimento** | Intensidade do sentimento | `-0.8` (muito negativo) a `1.0` (muito positivo) |
| **Categoria** | Tema principal | Segurança Pública, Educação, Saúde, etc. |
| **Entidades Citadas** | Nomes próprios reais | Polícia Federal, UFRN, Fátima Bezerra |
| **Municípios** | Cidades do RN identificadas | Natal, Mossoró, Caicó |
| **Tipo de Evento** | Classificação do acontecimento | Operação Policial, Acidente, Evento Cultural |
| **Tópicos** | Palavras-chave centrais | BR-304, Segurança, Tráfico |
| **Score de Relevância** | Impacto social (0 a 10) | `8.5` = alta relevância estadual |

---

## 🏗️ Arquitetura — Medallion (Bronze → Silver → Gold)

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        APACHE AIRFLOW (Orquestração)                   │
│                                                                         │
│   Task 1          Task 2           Task 3              Task 4           │
│   ┌──────┐       ┌──────┐        ┌──────────┐        ┌──────────┐      │
│   │Bucket│──────▶│Scraper│──────▶│Bronze S3 │──────▶│Silver IA │      │
│   │ S3   │       │RSS G1 │       │JSON Bruto│       │Gemini 3.5│      │
│   └──────┘       └──────┘        └──────────┘        └─────┬────┘      │
│                                                             │           │
│                                                             ▼           │
│                                                      ┌──────────┐      │
│                                              Task 5  │ Gold DW  │      │
│                                                      │PostgreSQL│      │
│                                                      └──────────┘      │
└─────────────────────────────────────────────────────────────────────────┘

  🥉 BRONZE              🥈 SILVER                   🥇 GOLD
  ─────────             ──────────                  ─────────
  Dados brutos          Enriquecimento              Star Schema
  do RSS G1 RN          via Gemini 3.5 Flash        no PostgreSQL
  (JSON no S3)          (JSON no S3)                (Tabelas Fato + Dimensões)
```

### Modelagem Dimensional (Star Schema)

```
                    ┌──────────────────┐
                    │  dim_entidades   │
                    │ ──────────────── │
                    │ id_entidade (PK) │
                    │ id_noticia (FK)  │
                    │ entidade_citada  │
                    └────────┬─────────┘
                             │
┌──────────────────┐         │         ┌──────────────────┐
│  dim_municipios  │         │         │   dim_eventos    │
│ ──────────────── │         │         │ ──────────────── │
│ id_municipio(PK) │    ┌────┴────┐    │ id_evento (PK)   │
│ id_noticia (FK)  ├────┤  FATO   ├────┤ id_noticia (FK)  │
│ municipio        │    │NOTÍCIAS │    │ tipo_evento      │
└──────────────────┘    │─────────│    └──────────────────┘
                        │id_noticia│
                        │titulo    │
                        │resumo_ia │         ┌──────────────────┐
                        │sentimento│         │   dim_topicos    │
                        │score_sent│         │ ──────────────── │
                        │categoria │         │ id_topico (PK)   │
                        │tipo_event├─────────┤ id_noticia (FK)  │
                        │score_rel │         │ topico           │
                        │data_proc │         └──────────────────┘
                        └──────────┘
```

---

## 🛠️ Stack Tecnológica

| Camada | Tecnologia | Função |
|---|---|---|
| **Coleta** | Python + BeautifulSoup + RSS | Raspagem do feed de notícias do G1 RN |
| **Armazenamento** | LocalStack (AWS S3 local) | Data Lake simulado (camadas Bronze e Silver) |
| **IA/NLP** | Google Gemini 3.5 Flash | Análise de sentimento, categorização, extração de entidades e tópicos |
| **Data Warehouse** | PostgreSQL 15 | Modelagem dimensional Star Schema (Camada Gold) |
| **Orquestração** | Apache Airflow 2.8 | Agendamento e monitoramento do pipeline |
| **Infraestrutura** | Docker + Docker Compose | Containerização de todos os serviços |

---

## 📁 Estrutura do Projeto

```
pipeline-noticias-ia/
├── 01_bronze/
│   ├── scraper_g1.py           # Coleta via RSS do G1 RN (até 20 notícias)
│   └── ingestao_noticias.py    # Upload do JSON bruto para o S3 (Bronze)
├── 02_silver/
│   └── processamento_ia.py     # Enriquecimento com Gemini 3.5 Flash (structured output)
├── 03_gold/
│   └── carregamento_gold.py    # Modelagem dimensional e carga no PostgreSQL
├── 05_dataops/
│   └── dags/
│       └── dag_noticias_ia.py  # DAG do Airflow (orquestração do pipeline)
├── Dockerfile                   # Imagem customizada do Airflow com dependências
├── docker-compose.yml           # Declaração dos serviços Docker
├── init-db.sql                  # Inicialização de schemas no PostgreSQL
├── .gitignore                   # Proteção de dados sensíveis
└── README.md
```

---

## 🚀 Como Executar

### Pré-requisitos
- [Docker](https://docs.docker.com/get-docker/) e [Docker Compose](https://docs.docker.com/compose/install/) instalados
- Chave de API do Gemini (gratuita): [Google AI Studio](https://aistudio.google.com/apikey)

### 1. Clone o repositório
```bash
git clone https://github.com/SEU_USUARIO/pipeline-noticias-ia.git
cd pipeline-noticias-ia
```

### 2. Configure a chave da API
Crie um arquivo `.env` na raiz do projeto:
```bash
echo 'GEMINI_API_KEY="SUA_CHAVE_AQUI"' > .env
```
Substitua `SUA_CHAVE_AQUI` pela sua chave real obtida no [Google AI Studio](https://aistudio.google.com/apikey).

### 3. Suba os containers
```bash
docker compose up -d --build
```

### 4. Acesse o Airflow
Abra [http://localhost:8080](http://localhost:8080) no navegador.
- **Usuário:** `admin`
- **Senha:** `admin`

Ative a DAG `pipeline_noticias_g1_ia_v1` e clique em **Trigger DAG** para executar o pipeline.

### 5. Consulte os resultados

**Notícias enriquecidas pela IA (Silver):**
```bash
curl http://localhost:4566/pipeline-noticias-ia-bucket/silver/noticias_g1_enriquecidas.json | python3 -m json.tool
```

**Consultas analíticas no Data Warehouse (Gold):**
```bash
# Distribuição por categoria e sentimento
docker compose exec postgres_dw psql -U airflow -d airflow \
  -c "SELECT categoria, sentimento, COUNT(*) FROM gold.fato_noticias GROUP BY categoria, sentimento ORDER BY count DESC;"

# Municípios mais citados nas notícias
docker compose exec postgres_dw psql -U airflow -d airflow \
  -c "SELECT municipio, COUNT(*) as total FROM gold.dim_municipios GROUP BY municipio ORDER BY total DESC;"

# Trending topics da semana
docker compose exec postgres_dw psql -U airflow -d airflow \
  -c "SELECT topico, COUNT(*) as frequencia FROM gold.dim_topicos GROUP BY topico ORDER BY frequencia DESC LIMIT 10;"

# Notícias mais relevantes (score de impacto > 7)
docker compose exec postgres_dw psql -U airflow -d airflow \
  -c "SELECT titulo_original, categoria, score_relevancia FROM gold.fato_noticias WHERE score_relevancia >= 7 ORDER BY score_relevancia DESC;"

# Tipos de evento mais frequentes
docker compose exec postgres_dw psql -U airflow -d airflow \
  -c "SELECT tipo_evento, COUNT(*) as total FROM gold.dim_eventos GROUP BY tipo_evento ORDER BY total DESC;"
```

---

## 📈 Exemplos de Análises Possíveis

Com os dados estruturados na Camada Gold, você pode responder perguntas como:

- 🏙️ *Quais municípios do RN aparecem mais no noticiário?*
- 🔒 *Qual cidade teve mais notícias de segurança pública?*
- 📊 *Qual a distribuição de sentimentos por categoria?*
- 🔥 *Quais são os trending topics da semana?*
- ⚡ *Quais notícias têm maior impacto social (score > 7)?*
- 👤 *Quais figuras públicas e instituições são mais citadas?*
- 📅 *Quais tipos de evento dominam o noticiário?*

---

## 🔐 Segurança

- A chave de API do Gemini **nunca é versionada** no repositório (protegida pelo `.gitignore`).
- Ao clonar o projeto, crie um arquivo `.env` com sua chave antes de executar.
- As credenciais do Airflow e PostgreSQL são apenas para ambiente de desenvolvimento local.

---

## 📝 Licença

Este projeto é de uso educacional e para fins de portfólio.

---

<p align="center">
  Desenvolvido com ☕ e 🤖 por <strong>Cícero Júnior</strong>
</p>
