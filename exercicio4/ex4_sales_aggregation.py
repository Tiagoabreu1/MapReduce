from typing import List, Tuple, Dict
from collections import defaultdict
from datetime import datetime
from dataclasses import dataclass
import csv

@dataclass
class Transaction:
    """Representa uma transação de venda"""
    transaction_id: str
    product_id: str
    product_name: str
    category: str
    quantity: int
    price: float
    seller_id: str
    region: str
    timestamp: str  # formato: "2025-01-15 14:30:00"

    @property
    def total_value(self) -> float:
        """Valor total da transação"""
        return self.quantity * self.price

    @property
    def datetime(self) -> datetime:
        """Converte timestamp para datetime"""
        return datetime.strptime(self.timestamp, "%Y-%m-%d %H:%M:%S")


# ==================== TAREFA 1: VENDAS POR PRODUTO ====================

def map_sales_by_product(transaction: Transaction) -> Tuple[str, float]:
    # MAP: Extrai (product_id, valor_total)

    return (transaction.product_id, transaction.total_value)

def reduce_sales_by_product(product_id: str, values: List[float]) -> Tuple[str, Dict]:

    return (
        product_id,
        {
            'total_revenue': sum(values),
            'total_quantity': len(values),
            'num_transactions': len(values)
        }
    )


# ==================== TAREFA 2: VENDAS POR CATEGORIA ====================

def map_sales_by_category(transaction: Transaction) -> Tuple[str, Dict]:
    # MAP: Extrai (category, dados_transacao)

    return (
        transaction.category,
        {
            'revenue': transaction.total_value,
            'quantity': transaction.quantity
        }
    )

def reduce_sales_by_category(category: str, values: List[Dict]) -> Tuple[str, Dict]:
    total_rev = sum(v['revenue'] for v in values)
    total_qty = sum(v['quantity'] for v in values)

    return (
        category,
        {
            'revenue': total_rev,
            'quantity': total_qty
        }
    )


# ==================== TAREFA 3: ANÁLISE REGIONAL ====================

def map_sales_by_region(transaction: Transaction) -> Tuple[str, float]:
    # MAP: Extrai (region, valor_total)

    return (transaction.region, transaction.total_value)


# ==================== TAREFA 4: TOP VENDEDORES ====================

def map_seller_performance(transaction: Transaction) -> Tuple[str, Dict]:
    # MAP: Extrai dados de performance de vendedor

    return (
        transaction.seller_id,
        {
            'revenue': transaction.total_value,
            'quantity': transaction.quantity,
            'num_sales': 1
        }
    )


def reduce_seller_performance(seller_id: str, performances: List[Dict]) -> Tuple[str, Dict]:
    # REDUCE: Agrega performance de vendedor

    total_rev = sum(p['revenue'] for p in performances)
    total_qty = sum(p['quantity'] for p in performances)
    total_sales = sum(p['num_sales'] for p in performances)

    return (
        seller_id,
        {
            'total_revenue': total_rev,
            'total_quantity': total_qty,
            'total_sales': total_sales,
            'avg_sale_value': total_rev / total_sales
        }
    )


# ==================== TAREFA 5: ANÁLISE TEMPORAL ====================

def map_sales_by_hour(transaction: Transaction) -> Tuple[int, float]:
    # MAP: Extrai (hora_do_dia, valor)

    return (transaction.datetime.hour, transaction.total_value)


def map_sales_by_weekday(transaction: Transaction) -> Tuple[str, float]:
    # MAP: Extrai (dia_da_semana, valor)

    dias = ["Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado", "Domingo"]
    return (dias[transaction.datetime.weekday()], transaction.total_value)


def map_sales_by_month(transaction: Transaction) -> Tuple[str, float]:
    # MAP: Extrai (ano-mes, valor)

    dt = transaction.datetime
    return (f"{dt.year}-{dt.month:02d}", transaction.total_value)   


# ==================== FRAMEWORK MAPREDUCE COM COMBINER ====================

def mapreduce_with_combiner(data: List, map_func, reduce_func=None, combiner_func=None) -> List[Tuple]:
    # Fase MAP
    mapped = [map_func(item) for item in data]

    # Fase COMBINER (opcional) - mini-reduce local
    if combiner_func:
        # Agrupa resultados do map localmente
        local_grouped = defaultdict(list)
        for key, value in mapped:
            local_grouped[key].append(value)

        # Aplica combiner
        mapped = []
        for key, values in local_grouped.items():
            mapped.append(combiner_func(key, values))

    # Fase SHUFFLE
    shuffled = defaultdict(list)
    for key, value in mapped:
        shuffled[key].append(value)

    # Fase REDUCE
    if reduce_func:
        results = [reduce_func(key, values) for key, values in shuffled.items()]
    else:
        results = [(key, sum(values)) for key, values in shuffled.items()]

    return sorted(results, key=lambda x: x[1] if isinstance(x[1], (int, float)) else 0, 
                 reverse=True)


# ==================== TESTE ====================
if __name__ == "__main__":
    # Dataset de transações simuladas
    transactions = []

    with open("transactions.csv", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            transactions.append(
                Transaction(row["transaction_id"], row["product_id"], row["product_name"], row["category"], int(row["quantity"]), float(row["price"]), row["seller_id"], row["region"], row["timestamp"])
            )

    print("=" * 80)
    print("EXERCÍCIO 4: AGREGAÇÃO DE VENDAS COM MAPREDUCE")
    print("=" * 80)
    print(f"\nTotal de transações: {len(transactions)}")
    print(f"Valor total: R$ {sum(t.total_value for t in transactions):,.2f}")

    # Análise 1: Vendas por produto
    print("\n💰 TOP 5 PRODUTOS POR RECEITA:")
    print("-" * 80)
    produtos = mapreduce_with_combiner(
        transactions,
        map_sales_by_product,
        reduce_sales_by_product
    )
    # Ordenar produtos por receita total antes de exibir
    produtos_ordenados = sorted(
        produtos, 
        key=lambda x: x[1]['total_revenue'], 
        reverse=True
    )

    for product_id, stats in produtos_ordenados[:5]:
        print(f"Produto {product_id}: R$ {stats['total_revenue']:,.2f} - {stats['num_transactions']} transações")


    # Análise 2: Vendas por categoria
    print("\n📊 VENDAS POR CATEGORIA:")
    print("-" * 80)
    categorias = mapreduce_with_combiner(
        transactions,
        map_sales_by_category,
        reduce_sales_by_category
    )
    for categoria, dados in categorias:
        print(f"{categoria}: R$ {dados['revenue']:,.2f} "
            f"- {dados['quantity']} itens")

    # Análise 3: Vendas por região
    print("\n🗺️ VENDAS POR REGIÃO:")
    print("-" * 80)
    regioes = mapreduce_with_combiner(
        transactions,
        map_sales_by_region
    )
    for regiao, total in regioes:
        print(f"{regiao}: R$ {total:,.2f}")

    # Análise 4: Top vendedores
    print("\n🏆 TOP VENDEDORES:")
    print("-" * 80)
    vendedores = mapreduce_with_combiner(
        transactions,
        map_seller_performance,
        reduce_seller_performance
    )
    for sid, dados in vendedores:
        print(f"Vendedor {sid}: R$ {dados['total_revenue']:,.2f} "
            f"- {dados['total_sales']} vendas "
            f"- Ticket médio: R$ {dados['avg_sale_value']:,.2f}")

    # Análise 5: Distribuição temporal
    print("\n⏰ VENDAS POR HORA DO DIA:")
    print("-" * 80)
    horas = mapreduce_with_combiner(
        transactions,
        map_sales_by_hour
    )
    for hora, total in sorted(horas):
        print(f"{hora:02d}h: R$ {total:,.2f}")

    print("\n📅 VENDAS POR DIA DA SEMANA:")
    print("-" * 80)
    dias = mapreduce_with_combiner(
        transactions,
        map_sales_by_weekday
    )
    for dia, total in dias:
        print(f"{dia}: R$ {total:,.2f}")
    
    print("\n📆 VENDAS POR MÊS:")
    print("-" * 80)
    meses = mapreduce_with_combiner(
        transactions,
        map_sales_by_month
    )
    for mes, total in sorted(meses):
        print(f"{mes}: R$ {total:,.2f}")

    #=========================== ESCRITA NO ARQUIVO RESULTS.TXT ===========================
    
    output_lines = []
    output_lines.append("=" * 80)
    output_lines.append("EXERCÍCIO 4: AGREGAÇÃO DE VENDAS COM MAPREDUCE")
    output_lines.append("=" * 80)
    output_lines.append(f"\nTotal de transações: {len(transactions)}")
    output_lines.append(f"Valor total: R$ {sum(t.total_value for t in transactions):,.2f}")

    # Análise 1: Vendas por produto
    output_lines.append("\n💰 TOP 5 PRODUTOS POR RECEITA:")
    output_lines.append("-" * 80)
    produtos = mapreduce_with_combiner(
        transactions,
        map_sales_by_product,
        reduce_sales_by_product
    )
    # Ordenar produtos por receita total antes de exibir
    produtos_ordenados = sorted(
        produtos, 
        key=lambda x: x[1]['total_revenue'], 
        reverse=True
    )

    for product_id, stats in produtos_ordenados[:5]:
        output_lines.append(f"Produto {product_id}: R$ {stats['total_revenue']:,.2f} - {stats['num_transactions']} transações")


    # Análise 2: Vendas por categoria
    output_lines.append("\n📊 VENDAS POR CATEGORIA:")
    output_lines.append("-" * 80)
    categorias = mapreduce_with_combiner(
        transactions,
        map_sales_by_category,
        reduce_sales_by_category
    )
    for categoria, dados in categorias:
        output_lines.append(f"{categoria}: R$ {dados['revenue']:,.2f} "
            f"- {dados['quantity']} itens")

    # Análise 3: Vendas por região
    output_lines.append("\n🗺️ VENDAS POR REGIÃO:")
    output_lines.append("-" * 80)
    regioes = mapreduce_with_combiner(
        transactions,
        map_sales_by_region
    )
    for regiao, total in regioes:
        output_lines.append(f"{regiao}: R$ {total:,.2f}")

    # Análise 4: Top vendedores
    output_lines.append("\n🏆 TOP VENDEDORES:")
    output_lines.append("-" * 80)
    vendedores = mapreduce_with_combiner(
        transactions,
        map_seller_performance,
        reduce_seller_performance
    )
    for sid, dados in vendedores:
        output_lines.append(f"Vendedor {sid}: R$ {dados['total_revenue']:,.2f} "
            f"- {dados['total_sales']} vendas "
            f"- Ticket médio: R$ {dados['avg_sale_value']:,.2f}")

    # Análise 5: Distribuição temporal
    output_lines.append("\n⏰ VENDAS POR HORA DO DIA:")
    output_lines.append("-" * 80)
    horas = mapreduce_with_combiner(
        transactions,
        map_sales_by_hour
    )
    for hora, total in sorted(horas):
        output_lines.append(f"{hora:02d}h: R$ {total:,.2f}")

    output_lines.append("\n📅 VENDAS POR DIA DA SEMANA:")
    output_lines.append("-" * 80)
    dias = mapreduce_with_combiner(
        transactions,
        map_sales_by_weekday
    )
    for dia, total in dias:
        output_lines.append(f"{dia}: R$ {total:,.2f}")

    output_lines.append("\n📆 VENDAS POR MÊS:")
    output_lines.append("-" * 80)
    meses = mapreduce_with_combiner(
        transactions,
        map_sales_by_month
    )
    for mes, total in sorted(meses):
        output_lines.append(f"{mes}: R$ {total:,.2f}")

    # Junta tudo num único texto
    output_text = "\n".join(output_lines)

    with open("results/results.txt", "w", encoding="utf-8") as f:
        f.write(output_text)

    print("\n✅ Resultados salvos com sucesso em 'results/results.txt' ✅")