from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, count, avg, round as spark_round,
    month, year, hour, desc, countDistinct
)
from pyspark.sql.window import Window
from pyspark.sql.functions import dense_rank
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, TimestampType
)
import argparse
import os


def sales_analysis_spark(sales_file: str, out_dir: str = 'exercicio5/results/sales'):
    spark = SparkSession.builder \
        .appName('Sales Analysis') \
        .config('spark.driver.memory', '2g') \
        .getOrCreate()

    try:
        if not os.path.exists(os.path.dirname(sales_file)) and not os.path.isfile(sales_file):
            print(f'Arquivo de vendas não encontrado: {sales_file}')
            return

        schema = StructType([
            StructField('transaction_id', StringType(), True),
            StructField('product_id', StringType(), True),
            StructField('product_name', StringType(), True),
            StructField('category', StringType(), True),
            StructField('quantity', IntegerType(), True),
            StructField('price', DoubleType(), True),
            StructField('seller_id', StringType(), True),
            StructField('region', StringType(), True),
            StructField('timestamp', TimestampType(), True)
        ])

        sales_df = spark.read.option('header', 'true').schema(schema).csv(sales_file)

        # Calcula total_value
        sales_df = sales_df.withColumn('total_value', col('quantity') * col('price'))
        sales_df.createOrReplaceTempView('sales')

        os.makedirs(out_dir, exist_ok=True)

        # ===== ANÁLISE 1: RECEITA POR PRODUTO =====
        print('\n💰 TOP 10 PRODUTOS POR RECEITA:')
        print('-' * 80)
        prod_revenue = spark.sql(
            """
            SELECT product_id, product_name, SUM(total_value) AS total_revenue, COUNT(*) AS transactions, SUM(quantity) AS total_quantity
            FROM sales
            WHERE product_id IS NOT NULL
            GROUP BY product_id, product_name
            ORDER BY total_revenue DESC
            LIMIT 10
            """
        )
        prod_revenue.show(truncate=False)
        prod_revenue.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'top_products_by_revenue'), header=True)

        # ===== ANÁLISE 2: RECEITA POR CATEGORIA =====
        print('\n📊 RECEITA POR CATEGORIA:')
        print('-' * 80)
        cat_revenue = spark.sql(
            """
            SELECT category, ROUND(SUM(total_value),2) AS total_revenue, SUM(quantity) AS total_quantity, COUNT(*) AS transactions
            FROM sales
            GROUP BY category
            ORDER BY total_revenue DESC
            """
        )
        cat_revenue.show(truncate=False)
        cat_revenue.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'revenue_by_category'), header=True)

        # ===== ANÁLISE 3: PERFORMANCE DE VENDEDORES =====
        print('\n🏆 TOP 10 VENDEDORES:')
        print('-' * 80)
        seller_performance = spark.sql(
            """
            SELECT 
                seller_id,
                COUNT(*) as total_sales,
                SUM(quantity) as total_items_sold,
                ROUND(SUM(total_value), 2) as total_revenue,
                ROUND(AVG(total_value), 2) as avg_sale_value
            FROM sales
            GROUP BY seller_id
            ORDER BY total_revenue DESC
            LIMIT 10
            """
        )
        seller_performance.show(truncate=False)
        seller_performance.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'top_sellers'), header=True)

        # ===== ANÁLISE 4: VENDAS POR REGIÃO =====
        print('\n🗺️ VENDAS POR REGIÃO:')
        print('-' * 80)
        region_sales = spark.sql(
            """
            SELECT region, ROUND(SUM(total_value),2) AS total_revenue, SUM(quantity) AS total_quantity, COUNT(*) AS transactions
            FROM sales
            GROUP BY region
            ORDER BY total_revenue DESC
            """
        )
        region_sales.show(truncate=False)
        region_sales.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'sales_by_region'), header=True)

        # ===== ANÁLISE 5: ANÁLISE TEMPORAL (POR MÊS) =====
        print('\n📅 VENDAS POR MÊS:')
        print('-' * 80)
        monthly = spark.sql(
            """
            SELECT YEAR(timestamp) AS year, MONTH(timestamp) AS month, ROUND(SUM(total_value),2) AS total_revenue, SUM(quantity) AS total_quantity, COUNT(*) AS transactions
            FROM sales
            WHERE timestamp IS NOT NULL
            GROUP BY YEAR(timestamp), MONTH(timestamp)
            ORDER BY year, month
            """
        )
        monthly.show(truncate=False)
        monthly.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'sales_by_month'), header=True)

        # ===== ANÁLISE 6: TOP 3 PRODUTOS POR CATEGORIA =====
        print('\n🥇 TOP 3 PRODUTOS POR CATEGORIA:')
        print('-' * 80)
        product_revenue = spark.sql(
            """
            SELECT category, product_id, product_name, ROUND(SUM(total_value),2) AS total_revenue, SUM(quantity) AS total_quantity
            FROM sales
            GROUP BY category, product_id, product_name
            """
        )

        window_spec = Window.partitionBy('category').orderBy(desc('total_revenue'))
        ranked = product_revenue.withColumn('rank', dense_rank().over(window_spec)).filter(col('rank') <= 3)
        ranked.show(truncate=False)
        ranked.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'top_products_by_category'), header=True)

        # ===== ANÁLISE 7: COHORT ANALYSIS - VENDAS POR HORA DO DIA =====
        print('\n👥 COHORT ANALYSIS (Vendas por Hora do Dia):')
        print('-' * 80)
        # Agrupar diretamente a partir de sales_df para que 'seller_id' esteja disponível
        hourly = sales_df.groupBy(hour(col('timestamp')).alias('hour')).agg(
            spark_round(spark_sum('total_value'), 2).alias('total_revenue'),
            count('*').alias('transactions'),
            spark_round(avg('total_value'), 2).alias('avg_order_value'),
            countDistinct('seller_id').alias('distinct_sellers')
        ).orderBy('hour')

        hourly.show(truncate=False)
        hourly.coalesce(1).write.mode('overwrite').csv(os.path.join(out_dir, 'sales_by_hour'), header=True)

        print(f"\nResultados gravados em: {out_dir}")

    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description='Análise de Vendas com PySpark')
    parser.add_argument('--input', '-i', default=None, help='Caminho para o arquivo CSV de vendas')
    parser.add_argument('--out', '-o', default=None, help='Diretório de saída')
    args = parser.parse_args()

    # Resolve caminhos padrão relativos ao repositório se não fornecidos
    if args.input is None:
        default_input = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'exercicio4', 'transactions.csv'))
    else:
        default_input = args.input

    if args.out is None:
        default_out = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'exercicio5', 'results', 'sales'))
    else:
        default_out = args.out

    sales_analysis_spark(default_input, default_out)


if __name__ == '__main__':
    main()
