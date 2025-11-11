FROM python:3.9-slim

LABEL maintainer="IBMEC"
LABEL description="BigData MapReduce e PySpark"
LABEL version="1.0"

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    default-jre-headless \
    curl \
    wget \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"
# Spark será provido pelo pacote pyspark instalado via requirements.txt

WORKDIR /app

# Notas: não baixamos o tarball do Spark aqui. Usaremos `pyspark` via pip
# (já listado em requirements.txt) para executar os exemplos PySpark.

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY exercicio1/ ./exercicio1/
COPY exercicio2/ ./exercicio2/
COPY exercicio3/ ./exercicio3/
COPY exercicio4/ ./exercicio4/
COPY exercicio5/ ./exercicio5/
COPY scripts/run_exercises.py .

CMD ["python", "run_exercises.py"]