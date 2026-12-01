"""
Consumidor idempotente da fila SQS "guias" (contexto Rota Vital / Hemostart).

Como a fila SQS padrão garante entrega "pelo menos uma vez" (at-least-once),
uma mesma requisição pode ser entregue mais de uma vez. Este consumidor guarda
os requisicaoId já processados em um conjunto (set) em memória para ignorar
duplicatas, apagando a mensagem da fila mesmo quando já foi processada antes.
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
    """Processa o pedido gerando a guia, exigindo requisicaoId."""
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
    queue_url = sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
    pid = os.getpid()

    # Em produção, esse controle ficaria em banco de dados / Redis (persistente e compartilhado).
    # Aqui usamos um set em memória para demonstrar o conceito de forma simples.
    processados: set[str] = set()

    print(
        f"[{agora()}] [PID={pid}] Consumidor IDEMPOTENTE iniciado na fila '{QUEUE_NAME}'",
        flush=True,
    )

    try:
        while True:
            resposta = sqs.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=10,
                MessageSystemAttributeNames=["ApproximateReceiveCount"],
            )

            for m in resposta.get("Messages", []):
                receipt_handle = m["ReceiptHandle"]
                atributos = m.get("Attributes", {})
                req_id = "SEM_ID"

                try:
                    pedido = json.loads(m["Body"])
                    if isinstance(pedido, dict) and pedido.get("requisicaoId"):
                        req_id = pedido["requisicaoId"]

                    # Se já processamos esse requisicaoId, ignoramos a reexecução,
                    # mas apagamos a mensagem da fila para não ficar reentrando.
                    if req_id != "SEM_ID" and req_id in processados:
                        print(
                            f"[{agora()}] [PID={pid}] requisicaoId={req_id} "
                            f"DUPLICATA IGNORADA (já processada) -> removendo da fila",
                            flush=True,
                        )
                        sqs.delete_message(
                            QueueUrl=queue_url,
                            ReceiptHandle=receipt_handle,
                        )
                        continue

                    processar(pedido)
                    processados.add(req_id)

                    sqs.delete_message(
                        QueueUrl=queue_url,
                        ReceiptHandle=receipt_handle,
                    )
                except Exception as erro:
                    print(
                        f"[{agora()}] [PID={pid}] requisicaoId={req_id} "
                        f"falhou; volta para a fila: {erro} | atributos={atributos}",
                        flush=True,
                    )
    except KeyboardInterrupt:
        print(
            f"\n[{agora()}] [PID={pid}] Consumidor idempotente encerrado. "
            f"IDs processados: {sorted(processados)}",
            flush=True,
        )


if __name__ == "__main__":
    main()
