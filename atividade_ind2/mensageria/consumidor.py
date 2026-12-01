"""
Consumidor da fila SQS "guias" (contexto Rota Vital / Hemostart).

Lê pedidos de requisição de hospital da fila, gera a guia de transporte
e só remove (delete_message) a mensagem depois que o processamento dá certo.
Se falhar, a mensagem não é apagada e volta para a fila após o VisibilityTimeout.
"""

from datetime import datetime
import json
import os
import boto3


ENDPOINT_URL = "http://localhost:9324"
REGION_NAME = "us-east-1"
QUEUE_NAME = "guias"


def agora() -> str:
    """Retorna o horário atual formatado para facilitar a análise dos logs."""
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


def processar(pedido: dict) -> None:
    """
    Processa um pedido de transporte.
    Exige o campo 'requisicaoId'; caso contrário, lança ValueError para simular falha.
    """
    if "requisicaoId" not in pedido or not pedido["requisicaoId"]:
        raise ValueError("mensagem sem requisicaoId")

    req_id = pedido["requisicaoId"]
    hospital = pedido.get("hospital", "desconhecido")
    pid = os.getpid()

    print(
        f"[{agora()}] [PID={pid}] requisicaoId={req_id} -> guia G-{req_id} | hospital={hospital}",
        flush=True,
    )


def main() -> None:
    sqs = criar_cliente_sqs()
    # Descobre a URL completa da fila a partir do nome
    queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
    pid = os.getpid()

    print(
        f"[{agora()}] [PID={pid}] Consumidor iniciado na fila '{QUEUE_NAME}' ({queue_url})",
        flush=True,
    )

    try:
        while True:
            # Long polling: espera até 10s por mensagens e traz até 10 por chamada
            resposta = sqs.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=10,
                MessageSystemAttributeNames=["ApproximateReceiveCount"],
            )

            mensagens = resposta.get("Messages", [])
            for m in mensagens:
                corpo_raw = m["Body"]
                receipt_handle = m["ReceiptHandle"]
                atributos = m.get("Attributes", {})

                req_id = "SEM_ID"
                try:
                    pedido = json.loads(corpo_raw)
                    if isinstance(pedido, dict) and pedido.get("requisicaoId"):
                        req_id = pedido["requisicaoId"]

                    processar(pedido)

                    # Só confirma (apaga) a mensagem após processar sem erros
                    sqs.delete_message(
                        QueueUrl=queue_url,
                        ReceiptHandle=receipt_handle,
                    )
                except Exception as erro:
                    # Não chama delete_message: a mensagem volta à fila após o VisibilityTimeout
                    print(
                        f"[{agora()}] [PID={pid}] requisicaoId={req_id} "
                        f"falhou; volta para a fila: {erro} | atributos={atributos}",
                        flush=True,
                    )
    except KeyboardInterrupt:
        print(f"\n[{agora()}] [PID={pid}] Consumidor encerrado.", flush=True)


if __name__ == "__main__":
    main()
