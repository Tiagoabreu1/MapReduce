from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, lower, regexp_replace, col, desc
import time


# ==================== ABORDAGEM 1: RDD API ====================

def wordcount_rdd(input_file: str, output_dir: str):
    """
    WordCount usando RDD API (baixo nível)
    """
    sc = SparkContext("local[*]", "WordCount RDD")

    try:
        start_time = time.time()

        # 1️⃣ Lê o arquivo como RDD
        text_file = sc.textFile(input_file)

        # 2️⃣ Divide as linhas em palavras
        words = text_file.flatMap(lambda line: line.lower().split())

        # 3️⃣ Remove pontuação simples
        words = words.map(lambda w: ''.join(filter(str.isalpha, w)))

        # 4️⃣ Mapeia cada palavra para (palavra, 1)
        pairs = words.filter(lambda w: w != "").map(lambda w: (w, 1))

        # 5️⃣ Reduz por chave somando as ocorrências
        counts = pairs.reduceByKey(lambda a, b: a + b)

        # 6️⃣ Ordena em ordem decrescente
        sorted_counts = counts.sortBy(lambda x: x[1], ascending=False)

        # 7️⃣ Mostra top 20
        top_20 = sorted_counts.take(20)
        for word, count in top_20:
            print(f"{word:20s}: {count:,}")

        # 8️⃣ Salva resultados
        sorted_counts.saveAsTextFile(output_dir)

        elapsed = time.time() - start_time
        print(f"\n⏱️  Tempo de execução (RDD): {elapsed:.2f} segundos")

    finally:
        sc.stop()

# ==================== ABORDAGEM 2: DATAFRAME API ====================

def wordcount_dataframe(input_file: str, output_dir: str):
    """
    WordCount usando DataFrame API (alto nível)
    """
    spark = SparkSession.builder \
        .appName("WordCount DataFrame") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

    try:
        start_time = time.time()

        # 1️⃣ Lê o arquivo como DataFrame de texto
        df = spark.read.text(input_file)

        # 2️⃣ Converte para minúsculas e remove pontuação
        df_clean = df.select(
            lower(col("value")).alias("line")
        ).select(
            regexp_replace("line", "[^a-z ]", "").alias("line")
        )

        # 3️⃣ Divide as linhas em palavras e expande com explode()
        words = df_clean.select(explode(split(col("line"), " ")).alias("word"))

        # 4️⃣ Filtra vazios e conta
        word_counts = (words
                       .filter(col("word") != "")
                       .groupBy("word")
                       .count()
                       .orderBy(desc("count")))

        # 5️⃣ Mostra top 20
        word_counts.show(20, truncate=False)

        # 6️⃣ Salva em Parquet
        word_counts.write.mode("overwrite").parquet(output_dir)

        elapsed = time.time() - start_time
        print(f"\n⏱️  Tempo de execução (DataFrame): {elapsed:.2f} segundos")

    finally:
        spark.stop()

# ==================== ABORDAGEM 3: SPARK SQL ====================

def wordcount_sql(input_file: str):
    """
    WordCount usando Spark SQL
    """
    spark = SparkSession.builder.appName("WordCount SQL").getOrCreate()

    try:
        start_time = time.time()
        
        # Lê o arquivo
        df = spark.read.text(input_file)
        df.createOrReplaceTempView("documents")

        # Executa query SQL
        word_counts = spark.sql("""
            SELECT word, COUNT(*) AS count
            FROM (
                SELECT EXPLODE(SPLIT(REGEXP_REPLACE(LOWER(value), '[^a-z ]', ''), ' ')) AS word
                FROM documents
            )
            WHERE word != ''
            GROUP BY word
            ORDER BY count DESC
        """)

        word_counts.show(20, truncate=False)

        elapsed = time.time() - start_time
        print(f"\n⏱️  Tempo de execução (DataFrame): {elapsed:.2f} segundos")

    finally:
        spark.stop()

# ==================== TESTE ====================

if __name__ == "__main__":
    test_text = """
    Big Data is the future of technology.
    Data Science uses Big Data analytics.
    The future is Data driven and Big.
    Big Data Analytics is important for business.
    Machine Learning needs Big Data.
    """ * 100  # Replica para dataset maior

    with open("test_input.txt", "w") as f:
        f.write(test_text)

    print("=" * 80)
    print("EXERCÍCIO 5.1: WORDCOUNT COM PYSPARK")
    print("=" * 80)

    print("\n🔥 Executando WordCount com RDD API...")
    wordcount_rdd("test_input.txt", "output_rdd")

    print("\n🔥 Executando WordCount com DataFrame API...")
    wordcount_dataframe("test_input.txt", "output_dataframe")

    print("\n🔥 Executando WordCount com Spark SQL...")
    wordcount_sql("test_input.txt")
