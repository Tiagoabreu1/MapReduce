from typing import List, Tuple, Dict
from collections import defaultdict
import re, csv

# Dicionário de palavras positivas e negativas (simplificado)
POSITIVE_WORDS = {
    'excelente', 'ótimo', 'bom', 'maravilhoso', 'perfeito', 'adorei',
    'incrível', 'fantástico', 'recomendo', 'qualidade', 'satisfeito',
    'feliz', 'melhor', 'super', 'top', 'amei', 'positivamente'
}

NEGATIVE_WORDS = {
    'ruim', 'péssimo', 'horrível', 'terrível', 'decepcionante', 'odiei',
    'defeito', 'problema', 'insatisfeito', 'pior', 'lixo', 'péssima',
    'nunca', 'não recomendo', 'arrependido', 'fraude', 'triste'
}

class Review:
    # Classe para representar um review de produto

    def __init__(self, product_id: str, rating: int, text: str):
        self.product_id = product_id
        self.rating = rating  # 1 a 5 estrelas
        self.text = text.lower()

    def __repr__(self):
        return f"Review(product={self.product_id}, rating={self.rating})"


def calculate_sentiment_score(text: str) -> float:
    # Calcula score de sentimento baseado em palavras-chave

    words = re.findall(r'\b\w+\b', text)
    if not words:
        return 0
    
    total_palavras = len(words)
    positivas = sum(1 for word in words if word in POSITIVE_WORDS)
    negativas = sum(1 for word in words if word in NEGATIVE_WORDS)
    
    return (positivas - negativas) / total_palavras


def classify_sentiment(score: float) -> str:
    # Classifica sentimento baseado no score

    if score == 0:
        return 'neutro'
    elif score > 0.1:
        return 'positivo'
    else:
        return 'negativo'

# ==================== TAREFA 1: CLASSIFICAÇÃO DE SENTIMENTOS ====================

def map_sentiment(review: Review) -> Tuple[str, int]:
    # MAP: Classifica sentimento de cada review

    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    return (sentiment, 1)


def analyze_by_sentiment(reviews: List[Review]) -> Dict[str, int]:
    # Conta reviews por categoria de sentimento

    mapped = [map_sentiment(r) for r in reviews]
    
    # Reduce (Shuffle & Aggregate)
    counts = defaultdict(int)
    for sentiment, count in mapped:
        counts[sentiment] += count
        
    return dict(counts)


# ==================== TAREFA 2: ANÁLISE POR PRODUTO ====================

def map_product_sentiment(review: Review) -> Tuple[str, Tuple[str, int]]:
    # MAP: Mapeia produto -> (sentimento, 1)

    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    return (review.product_id, (sentiment, 1))


def reduce_product_sentiment(product_id: str, sentiments: List[Tuple[str, int]]) -> Dict:
    # REDUCE: Agrega sentimentos por produto

    counts = defaultdict(int)
    total = 0
    for sentiment, count in sentiments:
        counts[sentiment] += count
        total += count
    
    percentages = {s: (c / total) * 100 for s, c in counts.items()}
    
    return {
        "product_id": product_id,
        "total_reviews": total,
        "counts": dict(counts),
        "percentages": percentages
    }


# ==================== TAREFA 3: PALAVRAS MAIS COMUNS POR SENTIMENTO ====================

def map_words_by_sentiment(review: Review) -> List[Tuple[Tuple[str, str], int]]:
    # MAP: Extrai palavras agrupadas por sentimento

    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    
    words = re.findall(r'\b\w+\b', review.text)
    
    # Ignorar palavras que não estão nos dicionários para focar nas palavras-chave
    relevant_words = [w for w in words if w in POSITIVE_WORDS or w in NEGATIVE_WORDS]
    
    return [((sentiment, word), 1) for word in relevant_words]


# ==================== TAREFA 4: RATING vs SENTIMENTO ====================

def compare_rating_sentiment(review: Review) -> Tuple[str, Dict]:
    # Compara rating numérico com sentimento do texto

    score = calculate_sentiment_score(review.text)
    sentiment = classify_sentiment(score)
    
    is_match = False
    if review.rating >= 4 and sentiment == 'positivo':
        is_match = True
    elif review.rating <= 2 and sentiment == 'negativo':
        is_match = True
    elif review.rating == 3 and sentiment == 'neutro':
        is_match = True
        
    status = 'match' if is_match else 'mismatch'
    
    details = {
        'product_id': review.product_id,
        'rating': review.rating,
        'sentiment': sentiment,
        'text': review.text[:50] + '...' 
    }
    
    return (status, details)


# ==================== TESTE ====================
if __name__ == "__main__":
    reviews = []

    with open("reviews.csv", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            reviews.append(
                Review(row["product_id"], int(row["rating"]), row["text"])
            )

    print("=" * 80)
    print("EXERCÍCIO 3: ANÁLISE DE SENTIMENTOS EM REVIEWS")
    print("=" * 80)

    # Análise 1: Distribuição de sentimentos
    print("\n😊 DISTRIBUIÇÃO GERAL DE SENTIMENTOS:")
    print("-" * 80)
    sentiment_dist = analyze_by_sentiment(reviews)
    total = sum(sentiment_dist.values())
    for sentiment, count in sorted(sentiment_dist.items()):
        pct = (count / total) * 100
        bar = "█" * int(pct / 5)
        print(f"{sentiment.capitalize():15s} : {count:2d} ({pct:5.1f}%) {bar}")

    # Análise 2: Sentimentos por produto
    print("\n📦 ANÁLISE POR PRODUTO:")
    print("-" * 80)
    mapped_products = [map_product_sentiment(r) for r in reviews]
    # Shuffle & Group
    grouped_products = defaultdict(list)
    for product_id, sentiment_tuple in mapped_products:
        grouped_products[product_id].append(sentiment_tuple)
    # Reduce
    product_stats = [reduce_product_sentiment(pid, sents) for pid, sents in grouped_products.items()]
    for stat in sorted(product_stats, key=lambda x: x['product_id']):
        print(f"Produto: {stat['product_id']} ({stat['total_reviews']} reviews)")
        for sentiment, pct in sorted(stat['percentages'].items()):
            print(f"  - {sentiment.capitalize():<10s}: {pct:.1f}%")

    # Análise 3: Palavras mais comuns por sentimento
    print("\n📝 TOP PALAVRAS POR SENTIMENTO:")
    print("-" * 80)
    mapped_words = []
    for r in reviews:
        mapped_words.extend(map_words_by_sentiment(r))
    # Shuffle, Group & Reduce
    word_counts = defaultdict(int)
    for key, count in mapped_words:
        word_counts[key] += count
    
    # Organizar por sentimento
    words_by_sentiment = defaultdict(list)
    for (sentiment, word), count in word_counts.items():
        words_by_sentiment[sentiment].append((word, count))
    
    for sentiment, words in sorted(words_by_sentiment.items()):
        top_words = sorted(words, key=lambda x: x[1], reverse=True)[:3]
        print(f"Sentimento '{sentiment.capitalize()}':")
        for word, count in top_words:
            print(f"  - '{word}' (ocorreu {count} vez(es))")
        
    # Análise 4: Concordância rating vs sentimento
    print("\n🔍 ANÁLISE DE CONCORDÂNCIA (Rating vs Sentimento):")
    print("-" * 80)
    # Map
    comparisons = [compare_rating_sentiment(r) for r in reviews]
    # Reduce
    match_counts = defaultdict(int)
    mismatches = []
    for status, details in comparisons:
        match_counts[status] += 1
        if status == 'mismatch':
            mismatches.append(details)
            
    total_reviews = len(reviews)
    match_pct = (match_counts.get('match', 0) / total_reviews) * 100
    print(f"Concordância ('Match'): {match_counts.get('match', 0)} de {total_reviews} ({match_pct:.1f}%)")
    print(f"Discordância ('Mismatch'): {match_counts.get('mismatch', 0)} de {total_reviews} ({100-match_pct:.1f}%)")
    if mismatches:
        print("\nReviews com discordância:")
        for m in mismatches:
            print(f"  - ID: {m['product_id']}, Rating: {m['rating']}, Sentimento: '{m['sentiment']}', Texto: '{m['text']}'")
    
    #=========================== ESCRITA NO ARQUIVO RESULTS.TXT ===========================
    
    output_lines = []
    output_lines.append("=" * 80)
    output_lines.append("EXERCÍCIO 3: ANÁLISE DE SENTIMENTOS EM REVIEWS")
    output_lines.append("=" * 80)

    # Análise 1: Distribuição de sentimentos
    output_lines.append("\n😊 DISTRIBUIÇÃO GERAL DE SENTIMENTOS:")
    output_lines.append("-" * 80)
    sentiment_dist = analyze_by_sentiment(reviews)
    total = sum(sentiment_dist.values())
    for sentiment, count in sorted(sentiment_dist.items()):
        pct = (count / total) * 100
        bar = "█" * int(pct / 5)
        output_lines.append(f"{sentiment.capitalize():15s} : {count:2d} ({pct:5.1f}%) {bar}")

    # Análise 2: Sentimentos por produto
    output_lines.append("\n📦 ANÁLISE POR PRODUTO:")
    output_lines.append("-" * 80)
    mapped_products = [map_product_sentiment(r) for r in reviews]
    # Shuffle & Group
    grouped_products = defaultdict(list)
    for product_id, sentiment_tuple in mapped_products:
        grouped_products[product_id].append(sentiment_tuple)
    # Reduce
    product_stats = [reduce_product_sentiment(pid, sents) for pid, sents in grouped_products.items()]
    for stat in sorted(product_stats, key=lambda x: x['product_id']):
        output_lines.append(f"Produto: {stat['product_id']} ({stat['total_reviews']} reviews)")
        for sentiment, pct in sorted(stat['percentages'].items()):
            output_lines.append(f"  - {sentiment.capitalize():<10s}: {pct:.1f}%")

    # Análise 3: Palavras mais comuns por sentimento
    output_lines.append("\n📝 TOP PALAVRAS POR SENTIMENTO:")
    output_lines.append("-" * 80)
    mapped_words = []
    for r in reviews:
        mapped_words.extend(map_words_by_sentiment(r))
    # Shuffle, Group & Reduce
    word_counts = defaultdict(int)
    for key, count in mapped_words:
        word_counts[key] += count
    
    # Organizar por sentimento
    words_by_sentiment = defaultdict(list)
    for (sentiment, word), count in word_counts.items():
        words_by_sentiment[sentiment].append((word, count))
    
    for sentiment, words in sorted(words_by_sentiment.items()):
        top_words = sorted(words, key=lambda x: x[1], reverse=True)[:3]
        output_lines.append(f"Sentimento '{sentiment.capitalize()}':")
        for word, count in top_words:
            output_lines.append(f"  - '{word}' (ocorreu {count} vez(es))")

    # Análise 4: Concordância rating vs sentimento
    output_lines.append("\n🔍 ANÁLISE DE CONCORDÂNCIA (Rating vs Sentimento):")
    output_lines.append("-" * 80)
    # Map
    comparisons = [compare_rating_sentiment(r) for r in reviews]
    # Reduce
    match_counts = defaultdict(int)
    mismatches = []
    for status, details in comparisons:
        match_counts[status] += 1
        if status == 'mismatch':
            mismatches.append(details)
            
    total_reviews = len(reviews)
    match_pct = (match_counts.get('match', 0) / total_reviews) * 100
    output_lines.append(f"Concordância ('Match'): {match_counts.get('match', 0)} de {total_reviews} ({match_pct:.1f}%)")
    output_lines.append(f"Discordância ('Mismatch'): {match_counts.get('mismatch', 0)} de {total_reviews} ({100-match_pct:.1f}%)")
    if mismatches:
        output_lines.append("\nReviews com discordância:")
        for m in mismatches:
            output_lines.append(f"  - ID: {m['product_id']}, Rating: {m['rating']}, Sentimento: '{m['sentiment']}', Texto: '{m['text']}'")
    
    # Junta tudo num único texto
        output_text = "\n".join(output_lines)

    with open("results/results.txt", "w", encoding="utf-8") as f:
        f.write(output_text)

    print("\n✅ Resultados salvos com sucesso em 'results/results.txt' ✅")