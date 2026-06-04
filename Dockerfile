FROM apache/airflow:2.8.0-python3.10

USER airflow
RUN pip install --no-cache-dir \
    boto3 \
    pandas \
    pyarrow \
    google-genai \
    pydantic \
    beautifulsoup4 \
    lxml \
    requests \
    psycopg2-binary
