from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, to_timestamp, hour, col, sum as spark_sum, countDistinct
from pyspark.sql.types import IntegerType
import argparse
import os


def analyze_logs_spark(log_file: str, out_dir: str = "exercicio5/results/logs"):
    spark = SparkSession.builder \
        .appName("Log Analysis") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

    # Compatibilidade de parsing de timestamps entre versões do Spark.
    # Alguns formatos com timezone (ex: "01/Jan/2025:08:30:45 +0000")
    # podem falhar no parser novo do Spark >= 3.0. Forçamos o modo
    # LEGACY para manter comportamento compatível com versões antigas.
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")

    try:
        if not os.path.exists(os.path.dirname(log_file)) and not os.path.isfile(log_file):
            print(f"Arquivo de log não encontrado: {log_file}")
            return

        logs_df = spark.read.text(log_file)

        # Extrai campos principais: ip, timestamp, method, url, status, size
        parsed = logs_df.select(
            regexp_extract('value', r'^(\S+)', 1).alias('ip'),
            regexp_extract('value', r'\[([^\]]+)\]', 1).alias('timestamp'),
            regexp_extract('value', r'"(\S+)\s', 1).alias('method'),
            regexp_extract('value', r'"(?:\S+)\s+(\S+)', 1).alias('url'),
            regexp_extract('value', r'"\s(\d{3})\s', 1).cast(IntegerType()).alias('status'),
            regexp_extract('value', r'"\s\d{3}\s(\d+)', 1).cast(IntegerType()).alias('size')
        )

        # Converte timestamp. Exemplo: 01/Jan/2025:08:30:45 +0000
        # Inclui o timezone no formato (Z) para capturar offsets como +0000
        parsed = parsed.withColumn('timestamp_dt', to_timestamp('timestamp', 'dd/MMM/yyyy:HH:mm:ss Z'))

        parsed.createOrReplaceTempView('logs')

        os.makedirs(out_dir, exist_ok=True)

        print("\n📊 TOP 10 URLs MAIS ACESSADAS:")
        print("-" * 80)
        top_urls = spark.sql(
            """
            SELECT url, COUNT(*) AS access_count
            FROM logs
            WHERE url IS NOT NULL AND url != ''
            GROUP BY url
            ORDER BY access_count DESC
            LIMIT 10
            """
        )
        top_urls.show(truncate=False)
        top_urls.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'top_urls'), header=True)

        print("\n📊 DISTRIBUIÇÃO DE STATUS HTTP:")
        print("-" * 80)
        status_dist = spark.sql(
            """
            SELECT status, COUNT(*) AS count
            FROM logs
            WHERE status IS NOT NULL
            GROUP BY status
            ORDER BY count DESC
            """
        )
        status_dist.show(truncate=False)
        status_dist.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'status_distribution'), header=True)

        print("\n📊 TOP URLs POR BANDWIDTH (MB):")
        print("-" * 80)
        bandwidth = spark.sql(
            """
            SELECT url, ROUND(SUM(size)/1024.0/1024.0, 4) AS bandwidth_mb, COUNT(*) AS requests
            FROM logs
            WHERE size IS NOT NULL AND url IS NOT NULL AND url != ''
            GROUP BY url
            ORDER BY bandwidth_mb DESC
            LIMIT 20
            """
        )
        bandwidth.show(truncate=False)
        bandwidth.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'bandwidth_by_url'), header=True)

        print("\n📊 DISTRIBUIÇÃO DE ACESSOS POR HORA:")
        print("-" * 80)
        accesses_by_hour = spark.sql(
            """
            SELECT HOUR(timestamp_dt) AS hour, COUNT(*) AS accesses
            FROM logs
            WHERE timestamp_dt IS NOT NULL
            GROUP BY hour
            ORDER BY hour
            """
        )
        accesses_by_hour.show(truncate=False)
        accesses_by_hour.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'accesses_by_hour'), header=True)

        print("\n📊 IPs ÚNICOS POR HORA:")
        print("-" * 80)
        unique_ips = spark.sql(
            """
            SELECT HOUR(timestamp_dt) AS hour, COUNT(DISTINCT ip) AS unique_ips
            FROM logs
            WHERE timestamp_dt IS NOT NULL
            GROUP BY hour
            ORDER BY hour
            """
        )
        unique_ips.show(truncate=False)
        unique_ips.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'unique_ips_by_hour'), header=True)

        print("\n📊 TAXA DE ERROS (4xx e 5xx):")
        print("-" * 80)
        error_rate = spark.sql(
            """
            SELECT
              CASE
                WHEN status >= 400 AND status < 500 THEN '4xx Client Error'
                WHEN status >= 500 THEN '5xx Server Error'
                ELSE '2xx/3xx Success'
              END AS status_category,
              COUNT(*) AS count,
              ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM logs), 2) AS percentage
            FROM logs
            WHERE status IS NOT NULL
            GROUP BY status_category
            ORDER BY count DESC
            """
        )
        error_rate.show(truncate=False)
        error_rate.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'error_rate'), header=True)

        print(f"\nResultados gravados em: {out_dir}")

    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description='Análise de logs com PySpark')
    parser.add_argument('--input', '-i', default=None, help='Caminho para o arquivo de logs')
    parser.add_argument('--out', '-o', default=None, help='Diretório de saída')
    args = parser.parse_args()

    # Se input não for fornecido, resolve caminho relativo à raiz do projeto
    if args.input is None:
        default_input = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'exercicio2', 'logs', 'acessos.logs'))
    else:
        default_input = args.input

    # Default de saída relativo ao repositório
    if args.out is None:
        default_out = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'exercicio5', 'results', 'logs'))
    else:
        default_out = args.out

    analyze_logs_spark(default_input, default_out)


if __name__ == '__main__':
    main()
