"""
Gera um resumo comparativo do Experimento 2 a partir dos logs dos dois consumidores.

Mostra quantas guias válidas cada consumidor (PID) processou e exibe a ordem
cronológica completa para verificar se R-001..R-020 manteve a ordenação.
"""

from pathlib import Path
import re
import sys


LINHA_VALIDA_RE = re.compile(
    r"^\[(?P<ts>[^\]]+)\]\s+\[PID=(?P<pid>\d+)\]\s+requisicaoId=(?P<req>R-\d+)\s+->\s+guia\s+(?P<guia>G-R-\d+)"
)
LINHA_FALHA_RE = re.compile(
    r"^\[(?P<ts>[^\]]+)\]\s+\[PID=(?P<pid>\d+)\]\s+requisicaoId=(?P<req>\S+)\s+falhou; volta para a fila:"
)


def ler_eventos(caminhos: list[Path]):
    validos = []
    falhas = []
    por_consumidor: dict[str, list[str]] = {}

    for caminho in caminhos:
        if not caminho.exists():
            print(f"Arquivo não encontrado: {caminho}", file=sys.stderr)
            continue

        for linha in caminho.read_text(encoding="utf-8").splitlines():
            m_val = LINHA_VALIDA_RE.match(linha)
            if m_val:
                dados = m_val.groupdict()
                dados["arquivo"] = caminho.name
                validos.append(dados)
                chave = f"{caminho.name} (PID={dados['pid']})"
                por_consumidor.setdefault(chave, []).append(dados["req"])
                continue

            m_falha = LINHA_FALHA_RE.match(linha)
            if m_falha:
                dados = m_falha.groupdict()
                dados["arquivo"] = caminho.name
                falhas.append(dados)

    return validos, falhas, por_consumidor


def main() -> None:
    base = Path(__file__).parent / "evidencias"
    arquivos = [base / "exp2_consumidor1.txt", base / "exp2_consumidor2.txt"]

    validos, falhas, por_consumidor = ler_eventos(arquivos)

    print("=== RESUMO DO EXPERIMENTO 2 (2 CONSUMIDORES) ===")
    print(f"Total de mensagens válidas processadas: {len(validos)}")
    print(f"Total de falhas registradas (inválida): {len(falhas)}")
    print()

    print("--- Divisão de carga por consumidor ---")
    for consumidor, reqs in por_consumidor.items():
        print(f"  {consumidor}: {len(reqs)} mensagens -> {reqs}")
    print()

    validos_ordenados = sorted(validos, key=lambda item: item["ts"])
    sequencia_observada = [item["req"] for item in validos_ordenados]
    sequencia_esperada = [f"R-{i:03d}" for i in range(1, 21)]
    ordem_mantida = sequencia_observada == sequencia_esperada

    print("--- Ordem cronológica de processamento ---")
    for idx, item in enumerate(validos_ordenados, start=1):
        print(
            f"  {idx:02d}. [{item['ts']}] {item['arquivo']} (PID={item['pid']}) -> {item['req']}"
        )

    print()
    print(f"Ordem esperada (R-001..R-020): {sequencia_esperada}")
    print(f"Ordem observada:               {sequencia_observada}")
    print(f"Ordem estrita mantida? {'SIM' if ordem_mantida else 'NÃO'}")


if __name__ == "__main__":
    main()
