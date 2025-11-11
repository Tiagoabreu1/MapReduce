from typing import List, Tuple, Dict
from collections import defaultdict
from datetime import datetime
import re
import os

# Formato de log Apache: IP - - [timestamp] "METHOD URL PROTOCOL" STATUS SIZE
LOG_PATTERN = r'(\S+) - - \[(.*?)\] "(\S+) (\S+) (\S+)" (\d+) (\d+) (\S+)'

def parse_log_line(log_line: str) -> Dict:
    match = re.match(LOG_PATTERN, log_line)
    if not match:
        return {}
    
    ip, timestamp, method, url, protocol, status, size, country = match.groups()
    return {
        'ip': ip,
        'timestamp': timestamp,
        'method': method,
        'url': url,
        'protocol': protocol,
        'status': status,
        'size': size,
        'country': country
    }

# ==================== TAREFA 1: URLs MAIS ACESSADAS ====================

def map_urls(log_line: str) -> Tuple[str, int]:
    # MAP: Extrai URL de cada linha de log

    parsed = parse_log_line(log_line)
    return (parsed['url'], 1) if parsed else ("unknown", 1)


def reduce_urls(url: str, counts: List[int]) -> Tuple[str, int]:
    # REDUCE: Soma contagens de cada URL

    return (url, sum(counts))

# ==================== TAREFA 2: ANÁLISE DE STATUS HTTP ====================

def map_status(log_line: str) -> Tuple[str, int]:
    # MAP: Extrai código de status HTTP

    parsed = parse_log_line(log_line)
    return (parsed['status'], 1) if parsed else ("unknown", 1)

# ==================== TAREFA 3: IPs COM MAIS REQUISIÇÕES ====================

def map_ips(log_line: str) -> Tuple[str, int]:
    #MAP: Extrai IP de origem

    parsed = parse_log_line(log_line)
    return (parsed['ip'], 1) if parsed else ("unknown", 1)

# ==================== TAREFA 4: DISTRIBUIÇÃO POR HORA ====================

def map_hour(log_line: str) -> Tuple[int, int]:
    # MAP: Extrai hora do timestamp

    parsed = parse_log_line(log_line)
    # Timestamp exemplo: "01/Jan/2025:14:30:45 +0000"
    dt = datetime.strptime(parsed['timestamp'].split()[0], "%d/%b/%Y:%H:%M:%S")
    return (dt.hour, 1) if parsed else ("unknown", 1)

# =================== DESAFIO ADICIONAL 1: BANDWIDTH ANALYSIS ====================

def map_bandwidth(log_line: str) -> Tuple[str, int]:
    parsed = parse_log_line(log_line)
    size = int(parsed['size'])
    return (parsed['url'], size)

# =================== DESAFIO ADICIONAL 2: ERROR RATE ====================

def map_errors(log_line: str) -> Tuple[int, int]:
    parsed = parse_log_line(log_line)
    dt = datetime.strptime(parsed['timestamp'].split()[0], "%d/%b/%Y:%H:%M:%S")
    status = int(parsed['status'])
    # 1 se erro, 0 se sucesso
    is_error = 1 if 400 <= status < 600 else 0
    return (dt.hour, is_error)

def reduce_errors(hour: int, values: List[int]) -> Tuple[int, float]:
    total_requests = len(values)
    total_errors = sum(values)
    error_rate = total_errors / total_requests if total_requests > 0 else 0
    return (hour, error_rate)

# ==================== DESAFIO ADICIONAL 3: USER SESSIONS ====================

def analyze_sessions(logs: List[str], session_timeout_minutes=30):
    ip_requests = defaultdict(list)
    # Agrupa timestamps por IP
    for log_line in logs:
        data = parse_log_line(log_line)
        ip = data['ip']
        dt = datetime.strptime(data['timestamp'].split()[0], "%d/%b/%Y:%H:%M:%S")
        ip_requests[ip].append(dt)
    
    # Calcula sessões
    sessions = defaultdict(list)
    for ip, timestamps in ip_requests.items():
        timestamps.sort()
        session_start = timestamps[0]
        session_count = 1
        for t in timestamps[1:]:
            diff = (t - session_start).total_seconds() / 60
            if diff > session_timeout_minutes:
                session_count += 1
                session_start = t
        sessions[ip] = session_count
    return sessions

# ==================== DESAFIO ADICIONAL 4: GEOGRAPHIC ANALYSIS ====================

def map_country(log_line: str) -> Tuple[str, int]:
    parsed = parse_log_line(log_line)
    return (parsed['country'], 1) if parsed else ("unknown", 1)

def reduce_country(country: str, counts: List[int]) -> Tuple[str, int]:
    # REDUCE: Soma contagens de cada país

    return (country, sum(counts))

# ==================== FRAMEWORK MAPREDUCE GENÉRICO ====================

def mapreduce_generic(data: List[str], map_func, reduce_func=None) -> List[Tuple]:
    # Fase MAP
    mapped = [map_func(item) for item in data]

    # Fase SHUFFLE
    shuffled = defaultdict(list)
    for key, value in mapped:
        shuffled[key].append(value)

    # Fase REDUCE (se fornecida)
    if reduce_func:
        results = [reduce_func(key, values) for key, values in shuffled.items()]
    else:
        results = [(key, sum(values)) for key, values in shuffled.items()]

    # Ordena por valor (decrescente)
    return sorted(results, key=lambda x: x[1], reverse=True)


# ==================== TESTE ====================
if __name__ == "__main__":
    input_file = "logs/acessos.logs"
    output_file = "results/results.txt"

    # Verifica se o arquivo de logs existe
    if not os.path.exists(input_file):
        print(f"⚠️ Arquivo '{input_file}' não encontrado!")
    else:
        with open(input_file, "r", encoding="utf-8") as f:
            logs = [line.strip() for line in f if line.strip()]

        print("=" * 80)
        print("EXERCÍCIO 2: ANÁLISE DE LOGS DE SERVIDOR WEB")
        print("=" * 80)

        # Análise 1: URLs mais acessadas
        print("\n📊 TOP 5 URLs MAIS ACESSADAS:")
        print("-" * 80)
        url_results = mapreduce_generic(logs, map_urls)
        for i, (url, count) in enumerate(url_results[:5], 1):
            print(f"{i}. {url:30s} : {count:3d} acessos")

        # Análise 2: Distribuição de status HTTP
        print("\n📊 DISTRIBUIÇÃO DE CÓDIGOS HTTP:")
        print("-" * 80)
        status_results = mapreduce_generic(logs, map_status)
        for status, count in status_results:
            status_desc = {
                '200': 'OK',
                '201': 'Created',
                '404': 'Not Found',
                '500': 'Internal Server Error'
            }.get(status, 'Unknown')
            print(f"HTTP {status} ({status_desc:20s}) : {count:3d} requisições")

        # Análise 3: IPs com mais requisições
        print("\n📊 TOP 5 IPs COM MAIS REQUISIÇÕES:")
        print("-" * 80)
        ip_results = mapreduce_generic(logs, map_ips)
        for i, (ip, count) in enumerate(ip_results[:5], 1):
            print(f"{i}. {ip:20s} : {count:3d} requisições")

        # Análise 4: Distribuição por hora
        print("\n📊 DISTRIBUIÇÃO DE ACESSOS POR HORA:")
        print("-" * 80)
        hour_results = mapreduce_generic(logs, map_hour)
        for hour, count in sorted(hour_results, key=lambda x: x[0]):
            bar = "█" * count
            print(f"{hour:02d}:00 | {bar} ({count})")
        
        # Desafio adicional 1: Bandwidth analysis
        print("\n📊 TOTAL DE BYTES TRANSFERIDOS POR URL:")
        print("-" * 80)
        bandwidth_results = mapreduce_generic(logs, map_bandwidth)
        for url, total_bytes in bandwidth_results[:5]:
            print(f"{url:30s} : {total_bytes:8d} bytes")

        # Desafio adicional 2: Error rate
        print("\n📊 A taxa de erros (4xx e 5xx) por hora:")
        print("-" * 80)
        error_rate_results = mapreduce_generic(logs, map_errors, reduce_errors)
        # Ordenar por hora
        error_rate_results.sort(key=lambda x: x[0])
        for hour, rate in error_rate_results:
            print(f"{hour:02d}:00 - Taxa de erro: {rate:.2%}")

        # Desafio adicional 3: User sessions
        print("\n📊 Sessões de usuários com base em IP e timestamps:")
        print("-" * 80)
        sessions = analyze_sessions(logs)
        for ip, count in sessions.items():
            print(f"{ip:20s} : {count} sessões")
        
        # Desafio adicional 4: Geographic analysis
        print("\n📊 ACESSOS POR PAÍS:")
        print("-" * 80)
        country_results = mapreduce_generic(logs, map_country, reduce_country)
        for i, (country, count) in enumerate(country_results, 1):
            print(f"{i}. {country:30s} : {count:3d} acessos")
        
        output_lines = []
        output_lines.append("=" * 80)
        output_lines.append("EXERCÍCIO 2: ANÁLISE DE LOGS DE SERVIDOR WEB")
        output_lines.append("=" * 80)
        output_lines.append("")
        output_lines.append(f"📊 TOP 5 URLs MAIS ACESSADAS:")
        output_lines.append("-" * 80)
        url_results = mapreduce_generic(logs, map_urls)
        for i, (url, count) in enumerate(url_results[:5], 1):
            output_lines.append(f"{i}. {url:30s} : {count:3d} acessos")
        output_lines.append("")
        output_lines.append(f"📊 DISTRIBUIÇÃO DE CÓDIGOS HTTP:")
        output_lines.append("-" * 80)
        status_results = mapreduce_generic(logs, map_status)
        for status, count in status_results:
            status_desc = {
                '200': 'OK',
                '201': 'Created',
                '404': 'Not Found',
                '500': 'Internal Server Error'
            }.get(status, 'Unknown')
            output_lines.append(f"HTTP {status} ({status_desc:20s}) : {count:3d} requisições")
        output_lines.append("")
        output_lines.append(f"📊 TOP 5 IPs COM MAIS REQUISIÇÕES:")
        output_lines.append("-" * 80)
        ip_results = mapreduce_generic(logs, map_ips)
        for i, (ip, count) in enumerate(ip_results[:5], 1):
            output_lines.append(f"{i}. {ip:20s} : {count:3d} requisições")
        output_lines.append("")
        output_lines.append(f"📊 DISTRIBUIÇÃO DE ACESSOS POR HORA:")
        output_lines.append("-" * 80)
        hour_results = mapreduce_generic(logs, map_hour)
        for hour, count in sorted(hour_results, key=lambda x: x[0]):
            bar = "█" * count
            output_lines.append(f"{hour:02d}:00 | {bar} ({count})")
        output_lines.append("")
        output_lines.append(f"📊 TOTAL DE BYTES TRANSFERIDOS POR URL:")
        output_lines.append("-" * 80)
        bandwidth_results = mapreduce_generic(logs, map_bandwidth)
        for url, total_bytes in bandwidth_results[:5]:
            output_lines.append(f"{url:30s} : {total_bytes:8d} bytes")
        output_lines.append("")
        output_lines.append(f"📊 A taxa de erros (4xx e 5xx) por hora:")
        output_lines.append("-" * 80)
        error_rate_results = mapreduce_generic(logs, map_errors, reduce_errors)
        # Ordenar por hora
        error_rate_results.sort(key=lambda x: x[0])
        for hour, rate in error_rate_results:
            output_lines.append(f"{hour:02d}:00 - Taxa de erro: {rate:.2%}")
        output_lines.append("")
        output_lines.append(f"📊 Sessões de usuários com base em IP e timestamps:")
        output_lines.append("-" * 80)
        sessions = analyze_sessions(logs)
        for ip, count in sessions.items():
            output_lines.append(f"{ip:20s} : {count} sessões")
        output_lines.append("")
        output_lines.append(f"📊 ACESSOS POR PAÍS:")
        output_lines.append("-" * 80)
        country_results = mapreduce_generic(logs, map_country, reduce_country)
        for i, (country, count) in enumerate(country_results, 1):
            output_lines.append(f"{i}. {country:30s} : {count:3d} acessos")

        # Junta tudo num único texto
        output_text = "\n".join(output_lines)

        # Escreve exatamente o mesmo conteúdo no arquivo results.txt
        with open(output_file, "w", encoding="utf-8") as f:
            f.write(output_text)

        print(f"\n✅ Resultados salvos em '{output_file}'.")