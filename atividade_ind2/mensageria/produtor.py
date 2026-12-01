"""
Produtor de pedidos para a fila SQS "guias" (contexto Rota Vital / Hemostart).

Publica 20 pedidos válidos (R-001..R-020) e 1 pedido inválido (sem requisicaoId)
para demonstrar o fluxo normal, divisão de carga e reentrega após falha.
"""

from datetime import datetime
import json
import boto3


ENDPOINT_URL = "http://localhost:9324"
REGION_NAME = "us-east-1"
QUEUE_NAME = "guias"


def agora() -> str:
    """Retorna o horário atual formatado para os logs."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def criar_cliente_sqs():
    """Cria o cliente boto3 apontando para o ElasticMQ local com credenciais fictícias."""
    return boto3.client(
        "sqs",
        endpoint_url=ENDPOINT_URL,
        region_name=REGION_NAME,
        aws_access_key_id="x",
        aws_secret_access_key="x",
    )


def main() -> None:
    sqs = criar_cliente_sqs()
    queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]

    total_enviadas = 0

    # 1) Publica 20 requisições válidas do hospital H-Recife
    for i in range(1, 21):
        req_id = f"R-{i:03d}"
        payload = {"requisicaoId": req_id, "hospital": "H-Recife"}
        sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(payload))
        total_enviadas += 1
        print(
            f"[{agora()}] Enviada requisicaoId={req_id} | payload={payload}",
            flush=True,
        )

    # 2) Publica 1 requisição inválida (sem requisicaoId) para provocar falha no consumidor
    payload_invalido = {"hospital": "H-Recife"}
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(payload_invalido))
    total_enviadas += 1
    print(
        f"[{agora()}] Enviada requisicaoId=SEM_ID (inválida) | payload={payload_invalido}",
        flush=True,
    )

    print(f"{total_enviadas} mensagens enviadas", flush=True)


if __name__ == "__main__":
    main()
