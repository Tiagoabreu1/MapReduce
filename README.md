# Atividade Prática MapReduce - Big Data e Cloud Computing

**Aluno:** Tiago Antonino de Abreu  
**Matrícula:** 202303211252 
**Data:** 04/11/2025

## Resumo Executivo
Repositório com exercícios práticos que demonstram conceitos de MapReduce e uso de PySpark para operações comuns de Big Data: contagem de palavras (WordCount), análise de logs, análise de sentimentos e agregação de vendas. Há também um exemplo de WordCount usando PySpark.

## Exercícios Implementados
- [x] Exercício 1: WordCount
- [x] Exercício 2: Log Analysis
- [x] Exercício 3: Sentiment Analysis
- [x] Exercício 4: Sales Aggregation
- [x] Exercício 5: Spark MapReduce
- [ ] Desafio Extra: Complete Big Data Pipeline

## Exercícios (resumo e execução)

1) Exercício 1 — WordCount (MapReduce em Python)
   - Arquivo: `exercicio1/ex1_wordcount.py`
   - Entrada de teste: `exercicio1/test_input.txt`
   - Resultado: `exercicio1/results.txt`
   - Execução:
     ```bash
     python exercicio1/ex1_wordcount.py
     ```

2) Exercício 2 — Log Analysis
   - Arquivo: `exercicio2/ex2_log_analysis.py`
   - Logs de exemplo: `exercicio2/logs/acessos.logs`
   - Resultado: `exercicio2/results/results.txt`
   - Execução:
     ```bash
     python exercicio2/ex2_log_analysis.py
     ```

3) Exercício 3 — Sentiment Analysis
   - Arquivo: `exercicio3/ex3_sentiment_analysis.py`
   - Dados de exemplo: `exercicio3/reviews.csv`
   - Resultado: `exercicio3/results/results.txt`
   - Execução:
     ```bash
     python exercicio3/ex3_sentiment_analysis.py
     ```

4) Exercício 4 — Sales Aggregation
   - Arquivo: `exercicio4/ex4_sales_aggregation.py`
   - Dados de exemplo: `exercicio4/transactions.csv`
   - Resultado: `exercicio4/results/results.txt`
   - Execução:
     ```bash
     python exercicio4/ex4_sales_aggregation.py
     ```

5) Exercício 5_1 — PySpark WordCount
   - Arquivo: `exercicio5/ex5_1_spark_wordcount.py`
   - Entrada de teste: `exercicio5/test_input.txt`
   - Resultado: (gerado pelo script; ver stdout ou salvar em arquivo conforme script)
   - Execução (local com PySpark instalado):
     ```bash
     python exercicio5/ex5_1_spark_wordcount.py
     ```

6) Exercício 5_2 — Spark Logs
   - Arquivo: `exercicio5/ex5_2_spark_logs.py`
   - Entrada de teste: `exercicio2/logs/acessos.logs`
   - Resultado: (gerado pelo script; ver stdout ou salvar em arquivo conforme script)
   - Execução (local com PySpark instalado):
     ```bash
     python exercicio5/ex5_2_spark_logs.py
     ```

7) Exercício 5_3 — Spark Sales
   - Arquivo: `exercicio5/ex5_3_spark_sales.py`
   - Entrada de teste: `exercicio4/transactions.csv`
   - Resultado: (gerado pelo script; ver stdout ou salvar em arquivo conforme script)
   - Execução (local com PySpark instalado):
     ```bash
     python exercicio5/ex5_3_spark_sales.py
     ```

## Executar todos os exercícios (script)
Há um script `scripts/run_exercises.py` que percorre e executa cada exercício. Para executar todos de uma vez:

```bash
pip install -r requirements.txt
python scripts/run_exercises.py
```

O script retorna código 0 se todos os exercícios terminarem com sucesso; caso algum falhe ele imprime o erro e retorna 1.

## Usando Docker (opcional)
O repositório inclui um `Dockerfile` que instala dependências e (opcionalmente) baixa/extrai uma distribuição do Apache Spark.

Build da imagem (local):
```bash
# Desativa BuildKit para ver o progresso do build/downs (útil para debugging de downloads)
DOCKER_BUILDKIT=0 docker build --progress=plain -t mapreduce-image .
```

Executar via docker-compose:
```bash
docker-compose up -d   # roda em background
docker-compose logs -f # ver logs em tempo real
```

## Resultados e localização dos arquivos
- Os resultados de cada exercício estão em: `exercicioN/results/` ou em `exercicioN/results.txt` conforme cada exercício.
- O script `scripts/run_exercises.py` também imprime os outputs no stdout quando executado.

## Dependências
Instale as dependências do `requirements.txt`:
```bash
pip install -r requirements.txt
```

Se preferir usar um ambiente virtual:
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Observações e desafios
- Durante o desenvolvimento do ambiente de execução no Docker, um dos principais desafios foi a tentativa de incorporar o download automático do Apache Spark por meio do comando wget no próprio Dockerfile. Essa abordagem resultou em atrasos significativos no processo de build, além de demandar diversas tentativas de ajuste de dependências e tempo de rede.
- Outro desafio relevante ocorreu durante o tratamento de datas e horas no Spark. O problema estava relacionado à conversão dos timestamps dos logs, que apresentavam variações de formato e informações de fuso horário. Para resolver a inconsistência, foi necessário ajustar a política de análise temporal do Spark utilizando a configuração spark.sql.legacy.timeParserPolicy = LEGACY, além de modificar a função to_timestamp para considerar o timezone ('dd/MMM/yyyy:HH:mm:ss Z').


## Contato / Créditos
- Autor: Tiago Antonino de Abreu
- Disciplina: Big Data & Cloud Computing