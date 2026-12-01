"""
Script auxiliar para testar o consumidor idempotente (opcional 8b).

Envia pedidos com requisicaoId duplicado (ex.: R-101 enviado 3 vezes e R-102 2 vezes)
para demonstrar que o consumidor_idempotente.py processa cada ID uma única vez e
ignora (mas apaga) as mensagens duplicadas.
"""

from datetime import datetime
import json
import boto3


ENDPOINT_URL = "http://localhost:9324"
REGION_NAME = "us-east-1"
QUEUE_NAME = "guias"


def agora() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def main() -> None:
    sqs = boto3.client(
        "sqs",
        endpoint_url=ENDPOINT_URL,
        region_name=REGION_NAME,
        aws_access_key_id="x",
        aws_secret_access_key="x",
    )
    queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]

    lote = [
        {"requisicaoId": "R-101", "hospital": "H-Recife"},
        {"requisicaoId": "R-102", "hospital": "H-Recife"},
        {"requisicaoId": "R-101", "hospital": "H-Recife"},  # duplicata
        {"requisicaoId": "R-102", "hospital": "H-Recife"},  # duplicata
        {"requisicaoId": "R-101", "hospital": "H-Recife"},  # duplicata
    ]

    for item in lote:
        sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(item))
        print(f"[{agora()}] Enviado: {item}", flush=True)

    print(f"{len(lote)} mensagens enviadas (com duplicatas propositais).", flush=True)


if __name__ == "__main__":
    main()
