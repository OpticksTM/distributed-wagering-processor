# Distributed Wagering Processor

Backend de processamento distribuído de apostas, desenvolvido para o desafio técnico da Jungle Gaming. Recebe transações por HTTP e AWS SQS, liquida movimentos em carteiras e mantém um ledger auditável no PostgreSQL.

[![TypeScript](docs/badges/typescript.svg)](https://www.typescriptlang.org/)
[![Bun](docs/badges/bun.svg)](https://bun.sh/)
[![NestJS](docs/badges/nestjs.svg)](https://nestjs.com/)
[![PostgreSQL](docs/badges/postgresql.svg)](https://www.postgresql.org/)
[![Docker](docs/badges/docker.svg)](https://docs.docker.com/compose/)
[![Python](docs/badges/python.svg)](https://www.python.org/)

[Executar](#executar-localmente) · [Simular](#simular-pelo-terminal) · [Testar](#testar) · [API HTTP](#api-http) · [Arquitetura](ARCHITECTURE.md)

## Visão geral

A API e o consumidor SQS usam o mesmo caso de uso. Para cada transação, o PostgreSQL coordena o bloqueio por carteira e persiste de forma atômica o resultado, o saldo, o lançamento do ledger e os eventos de integração. O relay publica os eventos registrados na outbox após o commit.

```mermaid
flowchart LR
    HTTP["API HTTP"] --> WAGER["Processar transação"]
    SQS["SQS de entrada"] --> WAGER
    WAGER --> POSTGRES[("PostgreSQL")]
    POSTGRES --> RELAY["Relay da outbox"]
    RELAY --> EVENTS["SQS de eventos"]
```

| Decisão | Aplicação |
| --- | --- |
| Dinheiro exato | `Money` encapsula `decimal.js`, recebe strings decimais e persiste valores em `numeric(38,2)`. |
| Concorrência por carteira | `FOR UPDATE` serializa movimentações da mesma carteira. Carteiras distintas podem avançar em paralelo. |
| Idempotência persistente | Constraints do PostgreSQL, recibo original e SHA-256 do payload canônico. Para SQS, a inbox deduplica mensagens pelo `messageId` do envelope. |
| Recuperação após falha | Outbox transacional, retry com backoff, DLQ e worker para referências recebidas fora de ordem. |

MikroORM gerencia as migrations e o contexto transacional. O Compose provisiona PostgreSQL e LocalStack, que emula as filas do AWS SQS no ambiente local. [Arquitetura e decisões técnicas](ARCHITECTURE.md) · [Enunciado da Jungle Gaming](https://github.com/junglegaming/backend-challenge#readme)

## Executar localmente

A forma mais direta é usar Docker com Compose v2. Na raiz do repositório, inicie os serviços e três réplicas da API.

```sh
docker compose --profile app up -d --build --wait --scale app=3
API="http://$(docker compose --profile app port --index 1 app 3000)"
printf '%s\n' "$API/health/ready"
```

O Compose executa a migration, inicia os workers e atribui uma porta local a cada réplica. Ao abrir a URL impressa, a resposta esperada é `{"status":"ok"}`.

<details>
<summary>Executar a API no host com Bun</summary>

```sh
bun install --frozen-lockfile
docker compose up -d --wait
bun run migration:up
bun run start
```

A API escuta em `http://127.0.0.1:3000`. O PostgreSQL e o LocalStack usam as portas locais `15432` e `14566`. Se alterar essas portas no Compose, ajuste `DATABASE_URL` e `SQS_ENDPOINT` nos comandos do Bun.

`bun run migration:down` reverte apenas a última migration aplicada. Reverter a migration inicial remove as tabelas do serviço e seus dados.

</details>

## Simular pelo terminal

Com o perfil `app` do Compose em execução, use o endereço da primeira réplica para demonstrar o fluxo na API.

```sh
API="http://$(docker compose --profile app port --index 1 app 3000)"
python3 scripts/demo.py "$API"
```

A demonstração cria duas carteiras fictícias no banco local e mostra o débito, o replay, o conflito de chave, um estorno fora de ordem, duas apostas simultâneas, o extrato e a reconciliação.

## Testar

A execução local validou **20 testes**, incluindo testes unitários e integração com PostgreSQL e SQS no LocalStack.

| Cenário | Resultado verificado |
| --- | --- |
| 50 envios simultâneos da mesma aposta | Uma transação aplicada e um único débito. |
| Duas apostas de R$ 80 em carteira de R$ 100 | Uma aprovação, uma rejeição e saldo de R$ 20. |
| Três instâncias disputando saldo | Consistência na mesma carteira e progresso em carteiras distintas. |
| Reversão recebida antes da aposta | Liquidação pelo worker quando a referência chega e rejeição por TTL quando ela expira. |
| Falha entre o commit e o ACK | Reentrega sem débito duplicado e publicação dos eventos pendentes. |
| Falhas de infraestrutura | Rollback atômico, retries, consumo durante falha da fila de eventos, recuperação da outbox e envio à DLQ. |

```sh
docker compose up -d --wait
bun run typecheck
bun test
```

Com o perfil `app` em execução, também é possível rodar a suíte inteira usando o Bun da imagem Docker.

```sh
docker compose --profile app run --rm --no-deps -T \
  -v "$PWD/test:/app/test:ro" app bun test
```

A suíte cria um banco temporário e filas FIFO próprias, exercita processos Bun distintos e remove esses recursos ao terminar. O usuário PostgreSQL configurado para os testes precisa poder criar e remover bancos. `bun run test:unit` executa os testes do domínio. `bun run test:integration` executa a suíte que depende dos serviços do Compose.

## API HTTP

| Método e rota | Comportamento |
| --- | --- |
| `POST /wallets` | Cria uma carteira por jogador e moeda. Um saldo inicial positivo gera a transação interna `OPENING` e seu crédito no ledger. |
| `GET /wallets/:walletId` | Retorna o saldo e a versão atuais. |
| `GET /wallets/:walletId/ledger?cursor=…&limit=50` | Retorna o extrato em ordem decrescente de versão. Passe o `nextCursor` recebido para consultar a próxima página. |
| `POST /wagering/transactions` | Submete uma aposta ou sua liquidação. O cabeçalho `Idempotency-Key` é obrigatório. |
| `GET /wagering/transactions/:transactionId` | Consulta o estado atual por ID interno. |
| `GET /providers/:providerId/wagering/transactions/:externalTransactionId` | Consulta o estado atual pelo identificador do provedor. |
| `POST /wallets/:walletId/reconciliation` | Compara o saldo armazenado com a soma do ledger e retorna a divergência, quando houver. |
| `GET /health/live` e `GET /health/ready` | Sinalizam processo em execução e disponibilidade de PostgreSQL e SQS. |
| `GET /metrics` | Expõe as métricas da instância no formato Prometheus. |

Os exemplos abaixo usam `curl` e a variável `API` da seção de execução. Para a API iniciada diretamente com Bun, use `API=http://127.0.0.1:3000`.

```sh
curl -fsS -X POST "$API/wallets" \
  -H 'Content-Type: application/json' \
  -d '{"playerId":"0192f28f-5dc0-7d58-bdb2-814ad6a0f4a1","initialBalance":{"amount":"100.00","currency":"BRL"}}'
```

Preencha `walletId` com o `id` retornado na abertura da carteira.

```sh
curl -fsS -X POST "$API/wagering/transactions" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: provider-a:bet-1' \
  -d '{
    "providerId":"provider-a",
    "externalTransactionId":"bet-1",
    "playerId":"0192f28f-5dc0-7d58-bdb2-814ad6a0f4a1",
    "walletId":"<id retornado>",
    "roundId":"round-1",
    "gameId":"game-1",
    "kind":"BET",
    "money":{"amount":"25.00","currency":"BRL"}
  }'
```

A aposta aprovada retorna `201` com saldo de `75.00`. Repeti-la com a mesma chave retorna `200` com o saldo registrado no resultado original e `idempotentReplay: true`. Operações aguardando referência retornam `202`. Payload inválido retorna `400`, recurso inexistente `404`, conflito de identidade ou chave `409`, rejeição de negócio `422` e indisponibilidade transitória de dependência `503`.

## SQS

O hook de inicialização cria `wager-transactions.fifo`, `wager-transactions-dlq.fifo` e `wager-events.fifo`. Em `wager-transactions.fifo`, envie o payload HTTP em `data` com `idempotencyKey`. O envelope leva `type: "WagerTransactionRequested"`, um `messageId` estável, `occurredAt` em ISO 8601 e, opcionalmente, `correlationId`. Use o ID da carteira como `MessageGroupId`. Eventos saem em `wager-events.fifo`, agrupados pela carteira.

## Configuração

| Variáveis | Padrão |
| --- | --- |
| `HOST`, `PORT` | `127.0.0.1`, `3000` ao rodar no host |
| `DATABASE_URL`, `DATABASE_POOL_SIZE` | `postgresql://wager:wager@127.0.0.1:15432/wager`, `12` conexões por instância |
| `SQS_ENDPOINT`, `AWS_REGION` | `http://127.0.0.1:14566`, `us-east-1` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `test`, `test` para LocalStack |
| `SQS_REQUEST_QUEUE`, `SQS_DLQ`, `SQS_EVENTS_QUEUE` | Nomes de fila indicados acima |
| `SQS_MAX_RECEIVES`, `SQS_VISIBILITY_SECONDS`, `SQS_WAIT_SECONDS`, `SQS_RETRY_BASE_SECONDS` | `5`, `30`, `10`, `2`. Mantenha `SQS_MAX_RECEIVES` alinhado com a política de redrive da fila. |
| `REFERENCE_INITIAL_DELAY_MS`, `REFERENCE_MAX_DELAY_MS`, `REFERENCE_TTL_MS` | `1000`, `300000`, `86400000` |
| `WORKERS_ENABLED`, `WORKER_POLL_MS` | `true`, `250` |

A porta `ProviderIdentityPort` vem configurada para aceitar chamadas no ambiente local. As regras financeiras, os códigos de falha e os compromissos de recuperação estão em [ARCHITECTURE.md](ARCHITECTURE.md).

Ícones das tecnologias distribuídos pelo [Simple Icons](https://simpleicons.org/).
