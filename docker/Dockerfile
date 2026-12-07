# Ambiente local equivalente ao AWS Glue 5.1: Spark 3.5.6, Python 3.11, Iceberg 1.10.0.
# Tudo que o pipeline precisa fica dentro da imagem: depois do build, roda sem internet
# (importante para a demonstração ao vivo).
# Base fixada no Debian 12 (bookworm): o python:3.11-slim passou a usar o Debian 13 (trixie), que
# não tem mais o Java 17. Spark 3.5 (o do Glue 5.1) é suportado até o Java 17; Java 21 não serve.
FROM python:3.11-slim-bookworm

ARG ICEBERG_VERSION=1.10.0

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl zip \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Jar do Iceberg copiado direto para a pasta de jars do Spark (sem resolver Maven em runtime).
RUN SPARK_JARS="$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
 && curl -fsSL -o "${SPARK_JARS}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"

ENV PYTHONPATH=/workspace/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ICEBERG_JAR_EMBUTIDO=1 \
    WAREHOUSE=/workspace/warehouse

WORKDIR /workspace
ENTRYPOINT ["bash", "/workspace/scripts/entrypoint.sh"]
CMD ["tudo"]
