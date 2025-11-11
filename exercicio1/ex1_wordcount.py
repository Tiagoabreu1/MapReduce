from typing import List, Tuple, Dict
from collections import defaultdict
import re
import os

def map_function(document: str) -> List[Tuple[str, int]]:
    # Fase MAP: Transforma cada documento em pares (palavra, 1)

    # 1. Remover pontuação e caracteres especiais
    cleaned = re.sub(r'[^\w\s]', '', document)
    # 2. Converter para minúsculas
    cleaned = cleaned.lower()
    # 3. Dividir em palavras
    words = cleaned.split()
    # 4. Retornar lista de pares (palavra, 1)
    return [(word, 1) for word in words]


def shuffle_and_sort(mapped_values: List[Tuple[str, int]]) -> Dict[str, List[int]]:
    # Fase SHUFFLE: Agrupa todos os valores pela chave

    grouped = defaultdict(list)
    for key, value in mapped_values:
        grouped[key].append(value)
    return grouped


def reduce_function(key: str, values: List[int]) -> Tuple[str, int]:
    # Fase REDUCE: Agrega valores para cada chave

    return (key, sum(values))


def mapreduce(documents: List[str]) -> List[Tuple[str, int]]:
    # Orquestra o processo MapReduce completo

    # 1. Aplicar map_function a cada documento
    mapped_results = []
    for doc in documents:
        mapped_results.extend(map_function(doc))
    # 2. Agrupar os resultados com shuffle_and_sort
    grouped = shuffle_and_sort(mapped_results)
    # 3. Aplicar reduce_function em cada grupo
    reduced = [reduce_function(word, counts) for word, counts in grouped.items()]
    # 4. Ordenar por frequência (decrescente)
    reduced.sort(key=lambda x: x[1], reverse=True)
    return reduced


# ==================== TESTE ====================
if __name__ == "__main__":
    input_file = "test_input.txt"
    output_file = "results.txt"

    # Verifica se o arquivo de entrada existe
    if not os.path.exists(input_file):
        print(f"⚠️ Arquivo '{input_file}' não encontrado!")
    else:
        with open(input_file, "r", encoding="utf-8") as f:
            documents = [line.strip() for line in f if line.strip()]

        print("=" * 60)
        print("EXERCÍCIO 1: WORDCOUNT COM MAPREDUCE")
        print("=" * 60)

        results = mapreduce(documents)

        print(f"\nTotal de palavras únicas: {len(results)}")
        print(f"\nTop 15 palavras mais frequentes:")
        print("-" * 60)

        for i, (word, count) in enumerate(results[:15], 1):
            print(f"{i:2d}. {word:20s}: {count:3d}")
        
        output_lines = []
        output_lines.append("=" * 60)
        output_lines.append("EXERCÍCIO 1: WORDCOUNT COM MAPREDUCE")
        output_lines.append("=" * 60)
        output_lines.append("")
        output_lines.append(f"Total de palavras únicas: {len(results)}")
        output_lines.append("")
        output_lines.append("Top 15 palavras mais frequentes:")
        output_lines.append("-" * 60)

        for i, (word, count) in enumerate(results[:15], 1):
            output_lines.append(f"{i:2d}. {word:20s}: {count:3d}")

        # Junta tudo num único texto
        output_text = "\n".join(output_lines)

        # Escreve exatamente o mesmo conteúdo no arquivo results.txt
        with open(output_file, "w", encoding="utf-8") as f:
            f.write(output_text)

        print(f"\n✅ Resultados salvos em '{output_file}'.")