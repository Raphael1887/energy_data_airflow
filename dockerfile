# Dockerfile

# 1. Définit la version d'Airflow à utiliser comme argument (correspond à la 2.7.3 de votre compose)
ARG AIRFLOW_VERSION=2.7.3
FROM apache/airflow:${AIRFLOW_VERSION}

# 2. Copie le fichier requirements.txt (qui contient les providers Spark et Postgres)
# dans le répertoire racine du conteneur.
COPY requirements.txt /

# 3. Exécute pip pour installer toutes les dépendances listées dans requirements.txt.
# L'option --no-cache-dir est standard dans les builds Docker pour réduire la taille de l'image.
RUN pip install --no-cache-dir -r /requirements.txt