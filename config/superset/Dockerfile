# Dockerfile pour Superset + Hive + SASL

FROM apache/superset:latest

# Installer les dépendances système nécessaires pour SASL, Thrift et compilation
USER root
RUN apt-get update && apt-get install -y \
    build-essential \
    gcc g++ \
    python3-dev \
    libsasl2-dev \
    libkrb5-dev \
    libssl-dev \
    libffi-dev \
    curl \
    default-libmysqlclient-dev \
    --no-install-recommends && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Les packages Python seront installés dans l'entrypoint script
# après activation du venv pour garantir qu'ils sont dans le bon environnement

# Créer le home
WORKDIR /home/superset
ENV SUPERSET_HOME=/home/superset/superset_home
RUN mkdir -p $SUPERSET_HOME


# Copier le script d'entrée
COPY config/superset/docker-entrypoint.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

# Passer à l'utilisateur superset pour l'exécution
USER superset

EXPOSE 8088

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]

