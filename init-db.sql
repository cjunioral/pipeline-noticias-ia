-- O usuário 'airflow' e o banco 'airflow' são criados automaticamente pelas variáveis de ambiente do docker-compose.yml.
-- Aqui criamos apenas o banco de dados propai_dw e configuramos os privilégios.

CREATE DATABASE propai_dw OWNER airflow;
GRANT ALL PRIVILEGES ON DATABASE propai_dw TO airflow;