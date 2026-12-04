
FROM bitnamilegacy/spark:3.5

USER root

# Installer le connecteur Python PostgreSQL
RUN pip install --no-cache-dir psycopg2-binary==2.9.11

# Revenir à l'utilisateur non privilegie Bitnami
USER 1001
