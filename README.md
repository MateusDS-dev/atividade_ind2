# Atividade Individual 2 — Mensageria (Rota Vital / Hemostart)

Entrega da disciplina de Engenharia / Sistemas Distribuídos (**CESAR School**).  
Contexto: geração assíncrona de guias de transporte a partir de requisições hospitalares no projeto **Rota Vital (Hemostart)**, evidenciando:

1. Confirmação explícita: a mensagem só sai da fila após o processamento (`delete_message`);
2. Divisão de carga entre múltiplos consumidores;
3. Entrega *at-least-once* e ordenação de melhor esforço em filas padrão;
4. Reentrega após expiração do `VisibilityTimeout` em caso de falha (e isolamento opcional em DLQ).

---

## Caminho escolhido

- **Caminho A — ElasticMQ local** (compatível com Amazon SQS, sem conta AWS e sem cartão)
- **Endpoint:** `http://localhost:9324`
- **Região:** `us-east-1`
- **Credenciais fictícias:** `AWS_ACCESS_KEY_ID=x`, `AWS_SECRET_ACCESS_KEY=x`
- **Fila principal:** `guias` com `VisibilityTimeout=15`
- **Stack:** Docker + AWS CLI v2 + Python 3.12 + `boto3`

---

## Estrutura do repositório

```text
.
├── .gitignore
├── README.md
└── mensageria/
    ├── docker-compose.yml             # Sobe o ElasticMQ na porta 9324
    ├── requirements.txt               # Dependência boto3
    ├── produtor.py                    # Envia 20 pedidos válidos (R-001..R-020) + 1 inválido
    ├── consumidor.py                  # Lê a fila, processa e só apaga após sucesso
    ├── resumo_experimento2.py         # Analisa divisão de carga e ordem nos logs do Exp. 2
    ├── dlq_demo.py                    # Opcional (8a): demonstra RedrivePolicy com maxReceiveCount=3
    ├── consumidor_idempotente.py      # Opcional (8b): ignora duplicatas mantendo delete_message
    ├── produtor_duplicata.py          # Auxiliar (8b): envia requisições repetidas para teste
    └── evidencias/                    # Saídas reais de CLI e logs .txt dos experimentos
        ├── create-queue.txt
        ├── get-queue-attributes.txt
        ├── list-queues.txt
        ├── exp1_produtor.txt
        ├── exp1_consumidor.txt
        ├── exp2_produtor.txt
        ├── exp2_consumidor1.txt
        ├── exp2_consumidor2.txt
        ├── exp2_resumo.txt
        ├── dlq_evidencia.txt
        ├── idempotente_produtor.txt
        └── idempotente_evidencia.txt
```

---

## Como rodar do zero

### Pré-requisitos

- Docker Desktop rodando
- AWS CLI v2 (`aws --version`)
- Python 3.12 e `pip`

### 1. Instalar dependência Python

```zsh
pip3 install -r mensageria/requirements.txt
```

### 2. Subir o ElasticMQ (Terminal 1)

```zsh
docker run --rm -p 9324:9324 softwaremill/elasticmq-native
```

*(Alternativa com Compose: `docker compose -f mensageria/docker-compose.yml up`)*

### 3. Criar a fila `guias` (Terminal 2)

```zsh
export AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x AWS_DEFAULT_REGION=us-east-1
aws sqs create-queue --queue-name guias --attributes VisibilityTimeout=15 --endpoint-url http://localhost:9324
```

Para conferir os atributos da fila:

```zsh
aws sqs get-queue-attributes \
  --queue-url http://localhost:9324/000000000000/guias \
  --attribute-names All \
  --endpoint-url http://localhost:9324
```

### 4. Experimento 1 — Um consumidor + produtor

No Terminal 2, suba o consumidor:

```zsh
python3 -u mensageria/consumidor.py | tee mensageria/evidencias/exp1_consumidor.txt
```

No Terminal 3, execute o produtor:

```zsh
python3 -u mensageria/produtor.py | tee mensageria/evidencias/exp1_produtor.txt
```

Deixe o consumidor rodar por ~50 segundos para observar as 20 guias geradas e a mensagem inválida (`SEM_ID`) retornando a cada ~15 s com `ApproximateReceiveCount` crescendo (`1`, `2`, `3`, `4`...). Encerre com `Ctrl+C` e limpe a fila antes do próximo teste:

```zsh
aws sqs purge-queue --queue-url http://localhost:9324/000000000000/guias --endpoint-url http://localhost:9324
```

### 5. Experimento 2 — Dois consumidores simultâneos

Suba dois consumidores em terminais separados (PIDs diferentes):

- **Terminal 2:**
  ```zsh
  python3 -u mensageria/consumidor.py | tee mensageria/evidencias/exp2_consumidor1.txt
  ```
- **Terminal 3:**
  ```zsh
  python3 -u mensageria/consumidor.py | tee mensageria/evidencias/exp2_consumidor2.txt
  ```
- **Terminal 4:**
  ```zsh
  python3 -u mensageria/produtor.py | tee mensageria/evidencias/exp2_produtor.txt
  ```

Após processar o lote, gere o resumo comparativo de divisão e ordem:

```zsh
python3 mensageria/resumo_experimento2.py
```

### 6. Opcionais (em arquivos separados)

- **8a) Dead-Letter Queue (`maxReceiveCount=3`):** cria `guias-dlq` e `guias-com-dlq` com `RedrivePolicy` e demonstra a mensagem inválida migrando para a DLQ após 3 falhas:
  ```zsh
  python3 -u mensageria/dlq_demo.py
  ```
- **8b) Consumidor idempotente:** mantém `requisicaoId` já processados em `set` na memória, ignora duplicatas e ainda assim apaga da fila:
  ```zsh
  # Terminal A
  python3 -u mensageria/consumidor_idempotente.py
  # Terminal B
  python3 -u mensageria/produtor_duplicata.py
  ```

---

## Evidências coletadas

- Saídas da CLI: [create-queue.txt](mensageria/evidencias/create-queue.txt), [get-queue-attributes.txt](mensageria/evidencias/get-queue-attributes.txt), [list-queues.txt](mensageria/evidencias/list-queues.txt)
- Experimento 1: [exp1_produtor.txt](mensageria/evidencias/exp1_produtor.txt), [exp1_consumidor.txt](mensageria/evidencias/exp1_consumidor.txt)
- Experimento 2: [exp2_produtor.txt](mensageria/evidencias/exp2_produtor.txt), [exp2_consumidor1.txt](mensageria/evidencias/exp2_consumidor1.txt), [exp2_consumidor2.txt](mensageria/evidencias/exp2_consumidor2.txt), [exp2_resumo.txt](mensageria/evidencias/exp2_resumo.txt)
- Opcionais: [dlq_evidencia.txt](mensageria/evidencias/dlq_evidencia.txt), [idempotente_produtor.txt](mensageria/evidencias/idempotente_produtor.txt), [idempotente_evidencia.txt](mensageria/evidencias/idempotente_evidencia.txt)

---

## Vídeo de demonstração

- Link do vídeo (até 3 min): https://youtu.be/lJxdY6wdp_M?si=24DTpMh_JFeokkGy


---

## Perguntas da Atividade

### 1. Por que o consumidor só apaga a mensagem depois de processar? O que aconteceria se apagasse antes?

No SQS, o `receive_message` não tira a mensagem da fila: ele só a entrega e a deixa invisível por um tempo. Quem confirma que deu certo é o `delete_message`. Por isso o `consumidor.py` só chama o delete depois de `processar()` terminar sem erro. Se o processamento falhar (exceção, processo caindo, rede), a mensagem não foi apagada e volta para a fila quando o visibility timeout acaba, então outra tentativa acontece.

Se eu apagasse antes e depois desse erro, a requisição do hospital sumiria sem nunca gerar a guia, e ninguém ficaria sabendo. No Rota Vital isso significa um pedido de transporte perdido. No Experimento 1 deu para ver o lado bom: as 20 requisições válidas foram processadas e apagadas, mas a mensagem sem `requisicaoId` caiu no `except`, não foi apagada e voltou várias vezes (`evidencias/exp1_consumidor.txt`).

### 2. Com dois consumidores, como as mensagens se dividiram? A ordem foi mantida? O que a documentação do SQS diz sobre ordem nas filas padrão?

As 20 mensagens válidas se dividiram meio a meio: o consumidor com PID 7288 processou 10 (R-002, R-006, R-007, R-008, R-010, R-011, R-014, R-016, R-018, R-020) e o de PID 7298 processou as outras 10 (R-001, R-003, R-004, R-005, R-009, R-012, R-013, R-015, R-017, R-019). Nenhuma foi processada pelos dois, porque enquanto um consumidor está com a mensagem ela fica invisível para o outro. A inválida foi pegando as duas vezes alternadas: contagens 1, 2, 4 e 6 no PID 7298 e 3 e 5 no PID 7288 (`evidencias/exp2_resumo.txt`).

A ordem **não** foi mantida de forma estrita. R-006 terminou antes de R-004 e R-005, e R-012 antes de R-011. A documentação do SQS diz que as filas padrão (Standard) só oferecem ordenação de melhor esforço (*best-effort ordering*): as mensagens costumam sair perto da ordem de envio, mas podem chegar fora de ordem. Se a ordem for obrigatória, a saída é usar uma fila FIFO.

### 3. A fila padrão garante entrega pelo menos uma vez, e a mesma mensagem pode chegar duas vezes. O que isso exige do consumidor? Como vocês o tornariam idempotente?

Exige que o consumidor aguente receber a mesma mensagem mais de uma vez sem causar efeito duplicado. No Rota Vital, a mesma requisição não pode gerar duas guias nem acionar dois transportes. Uma duplicata pode acontecer, por exemplo, se o processamento demorar mais que o visibility timeout e a mensagem voltar para a fila enquanto o primeiro consumidor ainda trabalha, ou se o consumidor cair depois de processar e antes de apagar.

Para tornar idempotente, eu uso o `requisicaoId` como chave e guardo quais já foram processados. Se chegar um id que já está guardado, não gero a guia de novo, mas apago a mensagem para ela não ficar voltando. Fiz isso em `consumidor_idempotente.py`: mandei R-101 três vezes e R-102 duas vezes, e só a primeira de cada gerou guia; as 3 repetidas apareceram como "DUPLICATA IGNORADA" (`evidencias/idempotente_evidencia.txt`).

Limitação: no meu código os ids ficam num `set` em memória, que some se o consumidor reiniciar e não é compartilhado entre dois consumidores. Em produção eu guardaria no banco de dados (ou Redis) com chave única em `requisicaoId`, de preferência registrando o id na mesma transação que gera a guia.

### 4. Expliquem o visibility timeout com o que viram na mensagem inválida. Para que serve uma DLQ?

O visibility timeout é o tempo (15 s na fila `guias`) em que uma mensagem recebida fica escondida dos outros consumidores. Se o consumidor não apagar nesse prazo, ela volta a ficar visível e o `ApproximateReceiveCount` aumenta. Na mensagem inválida, que sempre falhava e nunca era apagada, isso apareceu direitinho no Experimento 1: ela voltou a cada cerca de 15 s, às 14:11:00 (contagem 1), 14:11:15 (2), 14:11:30 (3), 14:11:45 (4) e 14:12:00 (5). Sem nenhum limite ela ficaria nesse ciclo para sempre.

A DLQ (fila de mensagens mortas) serve para evitar esse ciclo: depois de um número máximo de recebimentos (`maxReceiveCount`), a fila move a mensagem problemática para outra fila. Assim a fila principal não fica presa tentando algo que nunca vai dar certo, e a mensagem fica guardada para alguém investigar ou reprocessar depois. No teste opcional com `maxReceiveCount=3`, a inválida falhou 3 vezes na fila principal (14:16:02, 14:16:17 e 14:16:32) e depois apareceu na `guias-dlq` às 14:16:50 (`evidencias/dlq_evidencia.txt`).

### 5. No Rota Vital, qual a diferença entre o hospital chamar a emissão de guia diretamente (síncrono) e passar por uma fila (assíncrono)? O que se ganha e o que se perde?

No modo síncrono, o hospital chama o serviço de emissão e fica esperando a guia voltar. Se o serviço estiver lento ou fora do ar, a requisição do hospital também falha ou trava. No modo assíncrono, o hospital só publica o pedido na fila e recebe a confirmação de que foi enfileirado; os consumidores geram as guias depois, no ritmo deles.

Ganha-se desacoplamento (o hospital não depende de o emissor estar no ar na hora), resiliência (os pedidos ficam guardados na fila se os consumidores caírem), absorção de picos de demanda e facilidade de escalar subindo mais consumidores, como vimos no Experimento 2. Perde-se a resposta imediata (a guia não volta na mesma chamada, então o hospital precisa consultar depois ou ser avisado), a garantia de ordem na fila padrão e a simplicidade: é preciso monitorar a fila e a DLQ e escrever consumidores idempotentes por causa da entrega "pelo menos uma vez".

---

## Uso de IA

- **Ferramentas:**  Claude 
- **Finalidade:**  Claude: revisão do repositório e do README.
- **Como validei:** Rodei os experimentos 1, 2 e os opcionais contra o ElasticMQ em Docker e conferi nos logs de `mensageria/evidencias/` os horários, os PIDs, a divisão das mensagens e o `ApproximateReceiveCount`. Conferi as respostas contra esses logs e contra a documentação do SQS, e li o código para conseguir explicá-lo em sala.
