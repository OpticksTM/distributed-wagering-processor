# Arquitetura

## Domínio e fronteira transacional

O domínio mantém `Money`, `Wallet`, `WagerTransaction`, `WalletLedgerEntry`, `InboxMessage`, `OutboxMessage` e os tipos de evento como classes TypeScript independentes do NestJS e do ORM. Factories de criação validam invariantes e factories de reidratação restauram o estado persistido. A aplicação depende das portas de persistência e telemetria. O controller HTTP e o consumidor SQS submetem operações ao mesmo serviço de aplicação.

`Money` recebe decimal em string e produz exatamente duas casas. Valida a moeda pela lista do ICU do Bun e compara valores com `decimal.js` de precisão 80. O armazenamento usa `numeric(38,2)`. A conversão para `Money` usa representação textual do PostgreSQL, preservando valores além da precisão de um ponto flutuante. Quantias financeiras nulas são rejeitadas. `LOSS` admite zero e registra somente a transação. Saldos iniciais iguais a zero criam carteira sem lançamento.

O MikroORM gerencia o pool, migrations, o `EntityManager` de cada transação e o mapeamento em leitura e gravação das carteiras. O adaptador usa SQL parametrizado no mesmo `EntityManager` para reservas idempotentes, locks e operações da inbox e outbox. Esse uso deixa explícitos os alvos de `ON CONFLICT`, a ordem dos locks e as cláusulas `SKIP LOCKED`.

Uma submissão por SQS reserva a inbox, lê um recibo existente ou bloqueia a carteira. Na mesma transação, grava o resultado, o saldo materializado, o ledger quando aplicável, a outbox e o processamento da inbox. O commit fecha a unidade de trabalho. O HTTP retorna e o consumidor pode confirmar a mensagem após esse ponto. Todas as escritas são revertidas em caso de falha intermediária.

## Concorrência, extrato e reconciliação

`SELECT … FOR UPDATE` serializa transições de uma carteira em `READ COMMITTED`. Cada requisição bloqueia uma única carteira. Uma referência de outro escopo é rejeitada após leitura, sem bloqueio da carteira referenciada. O worker de referências também inicia pela linha da carteira, com `SKIP LOCKED`. A versão nasce em 1 e avança apenas em movimentos financeiros. A abertura positiva registra seu crédito na versão 1.

A migração aplica unicidade da carteira por jogador e moeda, da transação por provedor e ID externo, da chave pública, da inbox, do lançamento por transação e do lançamento por versão. Um índice parcial garante uma reversão processada por referência e tipo. As constraints rejeitam valores negativos e impõem a aritmética do ledger. Triggers proíbem atualizações, deleções e truncamento do ledger. Uma segunda migration também impede que uma posição antiga seja preenchida depois de um lançamento mais novo na mesma carteira. Triggers diferidas conferem, no commit, a associação do lançamento à transação financeira, a cadeia de saldos e a posição atual da carteira.

O extrato pagina pela versão anterior à última posição retornada, codificada junto com o ID da carteira em cursor Base64URL. Novos lançamentos ficam antes da página já retornada, mantendo a continuação estável. A reconciliação calcula a soma de créditos e débitos em um único snapshot SQL e registra divergências em log e métrica. O saldo persistido fica disponível para comparação e investigação.

## Idempotência

A chave pública tem unicidade global. O ID externo tem unicidade por provedor. Para considerar uma submissão idêntica, o serviço exige a mesma chave e o mesmo hash dos campos de negócio. Os campos são o provedor, ID externo, jogador, carteira, rodada, jogo, tipo, valor e moeda, e a referência externa quando presente. A normalização converte UUIDs para minúsculas e fixa duas casas no valor monetário. O JSON é serializado em UTF-8, com chaves ordenadas recursivamente e campos opcionais ausentes omitidos. SHA-256 gera um hash hexadecimal. Cabeçalhos, correlação, identificadores de transporte e timestamps ficam fora do conteúdo hasheado.

A primeira resposta é persistida como recibo. Uma repetição retorna seu status e saldo originais com `idempotentReplay: true`, mesmo se a carteira ou a transação tiverem avançado. As rotas de consulta retornam o estado atual. Recuperar o recibo depois de uma corrida utiliza uma nova leitura em `READ COMMITTED`. A restrição única do PostgreSQL arbitra a inserção quando duas instâncias chegam juntas.

## Transições e referências

`PENDING` pode ir a `PENDING_REFERENCE`, `PROCESSED`, `REJECTED` ou `FAILED`. `PENDING_REFERENCE` pode permanecer em espera ou chegar a um estado terminal. `PROCESSED`, `REJECTED` e `FAILED` são terminais. Uma referência opcional em `WIN` identifica uma `BET` processada do mesmo escopo. `REFUND` exige `BET` e `ROLLBACK` aceita `BET`, `WIN` ou `REFUND`. A reversão deve corresponder ao valor integral e às cinco chaves de escopo do enunciado. A unicidade é por tipo de reversão, conforme a seção 7 do desafio.

O worker persiste a próxima tentativa e aplica backoff exponencial de 1 segundo, com teto de 5 minutos por tentativa. O TTL de 24 horas absorve atrasos operacionais sem manter promessas de liquidação indefinidamente. O worker rejeita com `REFERENCE_NOT_FOUND` ao atingir o TTL. As tentativas consultam o estado do banco e continuam após reinicialização.

| Código | Significado |
| --- | --- |
| `PLAYER_MISMATCH`, `CURRENCY_MISMATCH` | Jogador ou moeda incompatível com a carteira. |
| `INVALID_AMOUNT`, `BALANCE_LIMIT_EXCEEDED` | Movimento financeiro sem valor positivo ou saldo excederia a precisão do armazenamento. |
| `INSUFFICIENT_FUNDS` | O saldo é insuficiente para a aposta. |
| `REVERSAL_WOULD_OVERDRAW` | A reversão produziria saldo negativo. |
| `REFERENCE_NOT_FOUND` | A referência não ficou disponível dentro do TTL. |
| `REFERENCE_SCOPE_MISMATCH` | A referência pertence a outro provedor, jogador, carteira, moeda ou rodada. |
| `REFERENCE_KIND_INVALID`, `REFERENCE_NOT_PROCESSED` | Tipo incompatível ou referência em estado terminal sem aplicação. |
| `REFERENCE_AMOUNT_MISMATCH`, `REFERENCE_ALREADY_REVERSED` | Valor diferente da referência ou reversão desse tipo já processada. |
| `PROCESSING_FAILED` | Falha permanente ou tentativas esgotadas em SQS, registrada com status `FAILED` quando o banco está acessível. |

## Entrega, recuperação e ordenação

A chave da inbox é `(consumerName, messageId)`. Recebimentos repetidos conferem o hash e reutilizam o recibo. Alterar a chave de idempotência sob o mesmo identificador de entrega é conflito da inbox e vai para a DLQ. Rejeições de domínio já registradas e conflitos de identidade de uma transação recebem ACK. Mensagens inválidas, conflitos no ID da inbox, carteiras inexistentes e falhas permanentes vão para a DLQ. Falhas transitórias ajustam a visibilidade com backoff e preservam a mensagem para nova tentativa. Se o PostgreSQL estiver indisponível no esgotamento das tentativas, o redrive do SQS preserva a mensagem na DLQ para investigação. O shutdown aguarda o polling atual e os trabalhos em curso, deixa de iniciar novos recebimentos e fecha as conexões. Uma mensagem recebida durante a parada volta a ficar visível.

O consumidor resolve a fila de entrada separadamente da fila de eventos. Assim, a entrada continua em funcionamento durante uma falha isolada da fila de publicação. A readiness reporta a indisponibilidade enquanto ela durar.

O relay seleciona o primeiro evento pendente de cada carteira por ordem de inserção. Ele publica um evento por transação, com `FOR UPDATE SKIP LOCKED`, timeout de envio e backoff persistido. O lock é por linha de outbox. A decisão mantém ordem por carteira e permite que outras carteiras progridam enquanto uma aguarda envio. Uma falha entre o commit financeiro e o envio é recuperada pelo próximo relay. Se o processo cair depois de o SQS aceitar o envio e antes de o relay registrar a publicação, o evento pode ser reenviado com o mesmo `eventId`. O FIFO usa esse ID para deduplicação durante sua janela. Consumidores podem usar o mesmo ID para deduplicação persistente após a janela. Dentro de uma carteira, um evento com falha de publicação retarda os seguintes até o envio bem-sucedido. [Visibilidade no SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)

## Autenticação e diagnósticos

`ProviderIdentityGuard` delega à `ProviderIdentityPort`. A implementação local aceita requisições. Uma integração com Keycloak ou Zitadel pode substituir essa implementação, validar tokens OIDC e vincular a identidade autenticada do provedor ao `providerId` da requisição. As rotas de saúde continuam públicas. A fila é um canal interno e seu conteúdo segue a mesma validação de domínio da API.

As instâncias emitem logs JSON com IDs de correlação, mensagem, transação, carteira e provedor. Valores monetários, conteúdo integral de requisições e credenciais ficam fora dos logs. As métricas acompanham transações por status, duplicatas, retries, conflitos de lock, latência, mensagens visíveis na DLQ, atraso da outbox e divergência de reconciliação. Cada processo exporta suas próprias métricas e atualiza periodicamente os indicadores compartilhados de fila e outbox.

## Verificação

A suíte usa PostgreSQL e SQS no LocalStack, com banco e filas próprios por execução. Inclui migração reversível, deduplicação de 50 requisições HTTP paralelas, disputas entre três processos, independência entre carteiras, atomicidade quando a outbox falha, referências fora de ordem, publishers concorrentes, recuperação de fila de eventos indisponível, retry, DLQ e recuperação após encerrar um processo entre o commit e o ACK. Os cenários financeiros consultam a reconciliação e conferem saldo calculado, saldo armazenado e quantidade de lançamentos.
