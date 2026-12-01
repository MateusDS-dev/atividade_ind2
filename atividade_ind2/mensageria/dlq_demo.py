"""
Demonstração opcional de Dead Letter Queue (DLQ) com RedrivePolicy (maxReceiveCount=3).

Usa uma fila separada ('guias-com-dlq') apontando para 'guias-dlq' para não
alterar a configuração da fila principal 'guias' usada nos Experimentos 1 e 2.
"""

from datetime import datetime
import json
import time
import boto3


ENDPOINT_URL = "http://localhost:9324"
REGION_NAME = "us-east-1"
MAIN_QUEUE = "guias-com-dlq"
DLQ_QUEUE = "guias-dlq"


def agora() -> str:
    """Retorna o horário atual formatado."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def criar_cliente_sqs():
    """Cria o cliente boto3 para o ElasticMQ local."""
    return boto3.client(
        "sqs",
        endpoint_url=ENDPOINT_URL,
        region_name=REGION_NAME,
        aws_access_key_id="x",
        aws_secret_access_key="x",
    )


def main() -> None:
    sqs = criar_cliente_sqs()

    # 1) Garante a criação da DLQ e obtém seu ARN
    dlq_url = sqs.create_queue(QueueName=DLQ_QUEUE)["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(
        QueueUrl=dlq_url,
        AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    # 2) Cria a fila principal vinculada à DLQ via RedrivePolicy (maxReceiveCount=3)
    redrive_policy = json.dumps(
        {
            "deadLetterTargetArn": dlq_arn,
            "maxReceiveCount": 3,
        }
    )
    main_url = sqs.create_queue(
        QueueName=MAIN_QUEUE,
        Attributes={
            "VisibilityTimeout": "15",
            "RedrivePolicy": redrive_policy,
        },
    )["QueueUrl"]

    # Garante filas limpas para a demonstração
    sqs.purge_queue(QueueUrl=main_url)
    sqs.purge_queue(QueueUrl=dlq_url)
    time.sleep(1)

    print(f"[{agora()}] Fila principal: {main_url}", flush=True)
    print(f"[{agora()}] DLQ:            {dlq_url} (ARN={dlq_arn})", flush=True)
    print(f"[{agora()}] RedrivePolicy:  {redrive_policy}", flush=True)

    # 3) Publica 1 pedido válido e 1 inválido (sem requisicaoId)
    sqs.send_message(
        QueueUrl=main_url,
        MessageBody=json.dumps({"requisicaoId": "R-DLQ-01", "hospital": "H-Recife"}),
    )
    sqs.send_message(
        QueueUrl=main_url,
        MessageBody=json.dumps({"hospital": "H-Recife"}),
    )
    print(f"[{agora()}] Enviadas 1 mensagem válida e 1 inválida.", flush=True)

    # 4) Consome até a mensagem inválida falhar 3 vezes e ser movida para a DLQ
    dlq_encontrada = False
    for tentativa_loop in range(12):
        resp = sqs.receive_message(
            QueueUrl=main_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=5,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )

        for m in resp.get("Messages", []):
            atributos = m.get("Attributes", {})
            recebimentos = atributos.get("ApproximateReceiveCount", "?")
            try:
                pedido = json.loads(m["Body"])
                if "requisicaoId" not in pedido:
                    raise ValueError("mensagem sem requisicaoId")

                print(
                    f"[{agora()}] [Principal] requisicaoId={pedido['requisicaoId']} "
                    f"-> guia G-{pedido['requisicaoId']} (recebimento={recebimentos})",
                    flush=True,
                )
                sqs.delete_message(QueueUrl=main_url, ReceiptHandle=m["ReceiptHandle"])
            except Exception as erro:
                print(
                    f"[{agora()}] [Principal] requisicaoId=SEM_ID falhou; "
                    f"volta para a fila: {erro} | ApproximateReceiveCount={recebimentos}",
                    flush=True,
                )

        # Verifica se a mensagem inválida já foi movida para a DLQ
        dlq_resp = sqs.receive_message(
            QueueUrl=dlq_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=1,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        dlq_msgs = dlq_resp.get("Messages", [])
        if dlq_msgs:
            for dm in dlq_msgs:
                print(
                    f"[{agora()}] [DLQ '{DLQ_QUEUE}'] Mensagem recebida na DLQ! "
                    f"Body={dm['Body']} | Attributes={dm.get('Attributes', {})}",
                    flush=True,
                )
                sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=dm["ReceiptHandle"])
            dlq_encontrada = True
            break

    if not dlq_encontrada:
        print(f"[{agora()}] Aviso: mensagem não apareceu na DLQ dentro do tempo esperado.", flush=True)


if __name__ == "__main__":
    main()
