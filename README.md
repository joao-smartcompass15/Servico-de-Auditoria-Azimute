# servico-auditoria

Consome as mensagens que o gerenciador de processos (Azimute) e os demais serviços publicam no Kafka e:

1. **Audita tudo**: quem fez, quando, o quê, em qual município e por quê. A escrita vai para o **Cassandra** e a leitura sai do **Mongo**.
2. **Distribui aos usuários** as ações que o **catálogo** (`config/acoes.json`) manda distribuir. *O canal de entrega ainda não foi definido; por enquanto a distribuição só aparece no log.*
3. **Seleciona para execução** as ações que casam com os **filtros** (`config/filtros.json`). *A execução ainda não foi definida; por enquanto só aparece no log.*
4. **Publica ações no tópico (gatilho)** pela rota opcional `POST /api/v1/acoes`. A ação publicada segue o mesmo caminho de qualquer outra: é auditada e passa pelos filtros.

> Banco: Cassandra + Mongo é uma decisão deste projeto e uma exceção ao padrão da empresa ("produção em PostgreSQL").

## Como funciona

```
gerenciador ──────────────┐          ┌── grupo "servico-auditoria-gravacao" ─▶ audita no Cassandra
 (saída da auditoria)     │          │                                          + distribui (se o catálogo mandar)
                          ├─▶ Kafka ─┼── grupo "servico-auditoria-consulta" ──▶ grava no Mongo ──▶ API interna de consulta
POST :8081/api/v1/acoes ──┘  (tópico │                                                              ▲
 (gatilho, opcional)        azimute. │                                 API do gerenciador ──────────┘
                           mensagens)│                                 (auditoria.ler + município do token)
                                     └── grupo "servico-auditoria-executor" ──▶ filtros ─▶ executor (por enquanto: log)
```

- **Um tópico só, vários consumer groups.** No Kafka, ler não apaga a mensagem: cada grupo lê o tópico inteiro, no seu ritmo, e guarda a própria posição. O tópico é o registro de tudo, a auditoria grava tudo e o executor lê tudo e escolhe o que executar. Não há cópia para uma segunda fila. Cassandra e Mongo também não precisam se sincronizar: o Kafka é a fonte única.
- O serviço tem **ramos independentes**:
  - **gravação**: espera o Cassandra;
  - **leitura**: espera o Mongo e atende a projeção e a API de consulta;
  - **execução**: não usa banco;
  - **publicação** (opcional): não usa banco, só o Kafka.

  Com um banco fora, os outros ramos seguem funcionando, e o ramo parado insiste na conexão sozinho.
- **Leitores por grupo**: cada grupo tem `KAFKA_CONSUMIDORES` leitores, um por partição, que andam em paralelo. A ordem se mantém dentro de cada entidade, porque a mesma entidade cai sempre na mesma partição.
- **Confirmação**: o offset só entra na fila de confirmação depois que a gravação dá certo, e a fila é enviada ao Kafka a cada 1 s. Se o serviço morrer, até 1 s de mensagens é relido.
- **Banco lento ou fora**: o consumidor tenta a **mesma** mensagem de novo, com espera crescente de 0,2 s até 30 s. Não pula nada e não derruba o serviço.
- **Sem duplicata**: as gravações usam o `id` da mensagem como chave, então reprocessar não duplica.
- **Ordem entre auditar e distribuir**: primeiro audita, depois distribui. Nada é distribuído sem estar auditado.

### Alertas (inconformidades)

O registro é **sempre gravado**, porque a ação já aconteceu na plataforma. Quando algo foge da regra, ele vai com um alerta:

| Alerta | Quando |
|---|---|
| `motivo_obrigatorio_ausente` | a ação exige motivo no catálogo e ele veio vazio |
| `acao_fora_do_catalogo` | a ação não está no catálogo (é auditada, mas não é distribuída) |

Mensagem sem campo obrigatório (`id`, `acao`, `entidade`, `entidade_id`, `usuario_id`, `ocorrido_em`) ou com JSON quebrado é **descartada** e registrada no log.

## Catálogo de ações (`config/acoes.json`)

Uma entrada por ação que a plataforma emite. O nome segue o padrão **`entidade.particípio`**, concordando com o gênero (decisão de 23/11/2026): `lote.criado`, `processo.ficha_editada`, `solicitacao.reprovada`, `usuario.excluido`.

```json
{
  "solicitacao.criada":     { "distribuir": true,  "motivo_obrigatorio": false },
  "processo.ficha_editada": { "distribuir": false, "motivo_obrigatorio": true }
}
```

- `motivo_obrigatorio` acompanha as rotas em que a própria plataforma já exige motivo (`@Motivo`). Marcar `true` numa ação em que a tela não pede motivo faz **toda** ocorrência dela chegar com alerta.
- É lido na subida do serviço. Campo com erro de digitação impede o serviço de subir, de propósito.
- No Docker, o arquivo vai embutido na imagem. Para trocar sem rebuild, monte outro arquivo e aponte `CATALOGO_ACOES` para ele.

## Filtros de execução (`config/filtros.json`)

Decidem o que o executor pega do tópico. **Basta uma regra casar**; dentro de uma regra, **todos os campos preenchidos precisam bater**.

```json
{
  "regras": [
    { "acao": "solicitacao.*" },
    { "acao": "lote.editado", "tipo_usuario": "prefeitura" },
    { "acao": "cda.criada", "municipio_id": "<uuid>" }
  ]
}
```

| Campo | Obrigatório | Aceita |
|---|---|---|
| `acao` | sim | nome exato (`lote.editado`), curinga no fim (`lote.*`) ou `*` para todas |
| `entidade`, `tipo_usuario`, `municipio_id` | não | valor exato; ausente = qualquer valor |

- Lista vazia (`"regras": []`) é permitida: o executor lê o tópico e não executa nada.
- Lido na subida. Campo com erro de digitação ou curinga mal posto (`*.editado`) impede o serviço de subir, de propósito.
- No Docker, o arquivo vai embutido na imagem. Para trocar sem rebuild, monte outro arquivo e aponte `FILTROS_EXECUCAO` para ele.
- A regra inicial (`solicitacao.*`) é só um **exemplo**, para ver o fluxo funcionando. Defina as regras reais antes de ligar um executor de verdade.
- **O executor começa do fim do tópico** na primeira vez que sobe (grupo sem posição salva), para não reexecutar o histórico. Depois disso, continua de onde parou. Auditoria e projeção começam do início, porque precisam registrar tudo.
- **Entrega "pelo menos uma vez"**: numa queda, a mesma mensagem pode chegar de novo ao executor. O executor real deve usar o `id` para não executar duas vezes.

## Contrato da mensagem (v2)

Publicada no tópico `azimute.mensagens`, com a chave Kafka `<entidade>:<entidade_id>` (mantém a ordem por entidade).

```json
{
  "id": "uuid único",
  "acao": "lote.editado",
  "entidade": "lote",
  "entidade_id": "uuid",
  "usuario_id": "uuid",
  "tipo_usuario": "plataforma | prefeitura | escritorio | investidor",
  "municipio_id": "uuid (ausente ou vazio = ação de plataforma, sem município)",
  "ocorrido_em": "2026-11-23T10:00:00Z",
  "motivo": "opcional",
  "origem": "gestor-api",
  "requisicao_id": "opcional (X-Request-Id)",
  "dados": { "rota": "PATCH /lote/:id", "parametros": { "id": "..." }, "campos": ["nome", "prazo"] }
}
```

- `tipo_usuario`, `municipio_id`, `motivo`, `origem`, `requisicao_id` e `dados` são opcionais. Quando vêm, os de identificação têm no máximo 200 caracteres.
- `dados` precisa ser um objeto JSON. A plataforma manda **nomes** de campo, nunca valores (podem ser dado pessoal).
- No Mongo, `dados` vira documento consultável, por exemplo `db.historico.find({"dados.rota": "PATCH /lote/:id"})`.

## API de consulta (interna)

**Quem chama é a API do gerenciador, e mais ninguém.** Ela confere a permissão `auditoria.ler` do usuário e põe o município do token dele na consulta. Por isso esta API **não entra no Kong** e a porta não é publicada em produção.

Duas travas, nas três rotas:

1. **Token de serviço**: `Authorization: Bearer <AUDITORIA_TOKEN_SERVICO>`. Sem ele, ou com ele errado, responde **401**. Só `/healthz` fica aberta.
2. **Escopo obrigatório**: `municipio_id=<id>` **ou** `escopo=plataforma`, exatamente um. Sem escopo, responde **400**. Registro de outro município responde **404**, igual a um registro que não existe.

| Rota | O que devolve |
|---|---|
| `GET /api/v1/auditoria` | lista, mais recente primeiro |
| `GET /api/v1/auditoria/{id}` | um registro |
| `GET /api/v1/entidades/{entidade}/{entidade_id}/historico` | linha do tempo da entidade, mais antigo primeiro |
| `GET /healthz` | saúde (aberta) |

Filtros da lista: `usuario_id`, `entidade`, `entidade_id`, `acao`, `com_alerta=true`, `de` e `ate` (RFC 3339; `de` inclusivo, `ate` exclusivo), `pagina` (padrão 1) e `limite` (padrão 50, máximo 200).

## API de publicação (gatilho, interna e opcional)

`POST /api/v1/acoes`, na porta **8081**, coloca uma ação no tópico `azimute.mensagens`. Dali ela segue o caminho de qualquer outra mensagem.

- **Só sobe com `AUDITORIA_TOKEN_PUBLICACAO` definida**, com no mínimo 32 caracteres e **diferente** do token de consulta. Quem consulta não publica, e quem publica não consulta.
- Servidor e porta **separados** da consulta, e sem banco: com Cassandra ou Mongo fora, a publicação continua.
- Como a consulta, **não entra no Kong** e a porta não é publicada em produção.
- Corpo: uma mensagem no contrato v2. **Campo desconhecido é recusado**: um `usuarioId` no lugar de `usuario_id` não vira, em silêncio, uma mensagem sem usuário.
- `id` ausente: o serviço gera um UUID. Para poder **reenviar sem duplicar**, mande o seu próprio `id`.
- `ocorrido_em` ausente: usa o momento do recebimento.
- Ação fora do catálogo **é aceita**: o tópico registra tudo, e a auditoria grava com o alerta `acao_fora_do_catalogo`.

| Status | Quando |
|---|---|
| `202` | publicada; o corpo traz o `id` |
| `400` | JSON inválido, campo desconhecido, mais de uma mensagem ou mensagem fora do contrato |
| `401` | sem o token de publicação |
| `413` | corpo maior que 64 KiB |
| `503` | o Kafka não confirmou; tente de novo **com o mesmo `id`** |

## Onde fica cada coisa

| Banco | Estrutura | Responde |
|---|---|---|
| Cassandra `auditoria` | `entity_history` | linha do tempo de uma entidade (quem pediu, mexeu, aprovou) |
| Cassandra `auditoria` | `user_actions` | o que um usuário fez num dia |
| Mongo `auditoria` | coleção `historico` | todas as consultas da API (índices com `municipio_id` na frente) |

Schema do Cassandra: `schema/cassandra.cql`. Pode rodar de novo à vontade: as colunas da v2 entram com `ALTER TABLE ... ADD IF NOT EXISTS`. O `municipio_id` fica fora da chave, porque os ids da plataforma são UUID globais.

| Pasta | Papel |
|---|---|
| `cmd/` | `main.go`: monta as peças e liga as três tarefas |
| `internal/dominio` | tipos centrais (`Mensagem`, `Registro`, `Catalogo`, `Filtro`, `Escopo`) |
| `internal/service` | regra de negócio (auditar, distribuir, consultar), testável sem infraestrutura |
| `internal/handlers` | entradas: consumidor Kafka e API HTTP (token de serviço + escopo) |
| `internal/database` | adaptadores Cassandra e Mongo |
| `internal/distribuicao` | entrega aos usuários (provisório: log) |
| `internal/execucao` | executor das ações filtradas (provisório: log) |
| `internal/publicacao` | publicador Kafka do gatilho |
| `internal/config` | variáveis de ambiente, catálogo e filtros |

## Kafka

### Produção: o Kafka do Dokploy

Em produção, o serviço **consome o Kafka que já roda no Dokploy**. Nada de Kafka sobe junto com ele: basta apontar `KAFKA_BROKERS` para os endereços desse Kafka. O tópico `azimute.mensagens` precisa existir lá (com replicação, se o Kafka do Dokploy tiver mais de um broker).

### Local: dois brokers e um nó de controle

O `docker-compose.yml` sobe um cluster **só para testar na máquina**:

- **`kafka1` e `kafka2`**: os brokers. Cada mensagem fica copiada nos dois.
- **`kafka-controle`**: um nó pequeno que só participa da votação (o KRaft precisa da maioria dos votantes de pé; com 3, aguenta perder 1).

Testado local (19/11/2026), derrubando o `kafka1`: as partições passaram para o `kafka2` sozinhas, a auditoria gravou a ação feita durante a queda em menos de 7 s e, ao religar, o `kafka1` recuperou as cópias em cerca de 20 s.

## Rodar local

Pré-requisito: Docker Desktop ligado e um `.env` com o token de serviço (modelo em `.env.example`; o `.env` não vai para o git).

```powershell
Copy-Item .env.example .env            # e troque o valor por um token aleatório
docker compose up -d --build           # sobe Kafka, Cassandra, Mongo e o serviço
docker compose logs -f servico-auditoria
```

O Cassandra leva cerca de um minuto para ficar pronto. Para rodar o serviço direto na máquina (útil para depurar no VS Code), defina `AUDITORIA_TOKEN_SERVICO` no terminal e:

```powershell
docker compose up -d kafka-init cassandra-init mongo
go run ./cmd
```

### Publicar mensagens de teste

```powershell
Get-Content -Encoding UTF8 exemplos\mensagens.jsonl | docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka1:19092,kafka2:19092 --topic azimute.mensagens
```

> O `-Encoding UTF8` é necessário: sem ele, o PowerShell 5.1 lê o arquivo como ANSI e estraga os acentos antes de enviar.

O arquivo tem dois municípios fictícios (A = `aaaaaaaa-…-00000000000a`, B = `bbbbbbbb-…-00000000000b`): um lote criado e duas edições de ficha no A (uma **sem** motivo), uma solicitação criada e reprovada no B, uma prefeitura criada pela plataforma (sem município), uma ação fora do catálogo, uma mensagem sem `usuario_id` e uma linha que não é JSON.

### Disparar pelo gatilho e ver no tópico

Defina `AUDITORIA_TOKEN_PUBLICACAO` no `.env` e suba de novo o serviço (`docker compose up -d servico-auditoria`). Em um terminal, acompanhe o tópico:

```powershell
docker compose exec kafka1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka1:19092 --topic azimute.mensagens --property print.key=true
```

Em outro, publique:

```powershell
$tokenPub = ((Get-Content .env | Select-String '^AUDITORIA_TOKEN_PUBLICACAO=').Line -split '=', 2)[1]
$corpo = '{"acao":"solicitacao.criada","entidade":"solicitacao","entidade_id":"30000000-0000-4000-8000-000000000003","usuario_id":"40000000-0000-4000-8000-000000000004","tipo_usuario":"plataforma","origem":"teste-manual"}'
$corpo | curl.exe -X POST -H "Authorization: Bearer $tokenPub" -H "Content-Type: application/json" --data-binary '@-' http://localhost:8081/api/v1/acoes
```

> O corpo vai pela entrada padrão (`@-`): passado direto no argumento, o PowerShell 5.1 tira as aspas do JSON.

O que deve aparecer:
1. a resposta `202` com o `id`;
2. a mensagem no terminal do `kafka-console-consumer`;
3. no log do serviço (`docker compose logs -f servico-auditoria`), `ação publicada no tópico` e, como `solicitacao.*` casa com o filtro de exemplo, `ação selecionada para execução`;
4. o registro na API de consulta (`?escopo=plataforma`).

Para ver quanto cada consumer group já leu do tópico:

```powershell
docker compose exec kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:19092 --describe --all-groups
```

### Consultar

```powershell
# Lê o token do .env para uma variável, sem mostrar na tela
$token = ((Get-Content .env | Select-String '^AUDITORIA_TOKEN_SERVICO=').Line -split '=', 2)[1]
$auth = "Authorization: Bearer $token"
$A = "aaaaaaaa-0000-4000-8000-00000000000a"

curl.exe -H $auth "http://localhost:8080/api/v1/auditoria?municipio_id=$A"
curl.exe -H $auth "http://localhost:8080/api/v1/entidades/processo/20000000-0000-4000-8000-000000000002/historico?municipio_id=$A"
curl.exe -H $auth "http://localhost:8080/api/v1/auditoria?municipio_id=$A&com_alerta=true"   # inconformidades
curl.exe -H $auth "http://localhost:8080/api/v1/auditoria?escopo=plataforma"
```

> Ao conferir no `cqlsh` via `docker compose exec -T`, os acentos aparecem quebrados na tela. O dado gravado está correto; é só a exibição do `cqlsh` sem terminal.

### Testes

```powershell
go test ./...
```

### Carga e queda (o "espancar")

O `cmd/carga` despeja mensagens **fictícias** no tópico, com municípios novos a cada execução. Mistura:
- ações com e sem motivo;
- ações fora do catálogo;
- 1% de mensagens sem `usuario_id`;
- 0,5% de linhas que não são JSON.

Em falha do Kafka, ele reenvia o lote. O resumo vai para `carga-ultima.json` (fora do git). Use só em ambiente local ou de homologação.

```powershell
go run ./cmd/carga -total 20000
```

Resultado em 23/11/2026, na máquina de desenvolvimento, que dividia CPU e memória com outros ambientes:

| Cenário | Resultado |
|---|---|
| Publicação | 3.500 a 4.800 mensagens/s |
| Consumo antes do ajuste (confirmação síncrona, 1 leitor) | ~100/s no Mongo e ~90/s no Cassandra |
| Consumo depois (confirmação em lote, 3 leitores) | ~1.600/s no Mongo e ~420/s no Cassandra (carga de 20 mil, banco pequeno) |
| **100 mil mensagens com queda no meio** | **98.484 de 98.484** no Mongo e no Cassandra: nada perdido, nada duplicado |
| API durante as quedas | fora só nos 2 s do reinício proposital do serviço; com o Cassandra desligado, ela continuou respondendo |

As quedas provocadas foram:
1. `kill` no `kafka1`, que era broker e líder do quorum, no meio da publicação;
2. Cassandra parado por 42 s;
3. o serviço reiniciado com o Cassandra ainda fora;
4. `kafka1` e Cassandra religados.

A conferência no Cassandra é feita **por partição**. Um `count(*)` com `ALLOW FILTERING` varre a tabela inteira e estoura o tempo do servidor.

## Variáveis de ambiente

| Variável | Padrão (local) |
|---|---|
| `AUDITORIA_TOKEN_SERVICO` | **sem padrão, obrigatória** (mínimo 32 caracteres). O mesmo valor vai na API do gerenciador |
| `KAFKA_BROKERS` | `localhost:9092,localhost:9094` (produção: o Kafka do Dokploy) |
| `KAFKA_TOPICO` | `azimute.mensagens` |
| `KAFKA_GRUPO_GRAVACAO` | `servico-auditoria-gravacao` |
| `KAFKA_GRUPO_CONSULTA` | `servico-auditoria-consulta` |
| `KAFKA_GRUPO_EXECUTOR` | `servico-auditoria-executor` |
| `KAFKA_CONSUMIDORES` | `3`: leitores por grupo, de 1 a 32. O ideal é igual ao número de partições do tópico; acima disso, os extras ficam parados |
| `CASSANDRA_HOSTS` | `localhost` |
| `CASSANDRA_KEYSPACE` | `auditoria` |
| `CASSANDRA_USUARIO` / `CASSANDRA_SENHA` | vazio (sem autenticação) |
| `MONGO_URI` | `mongodb://localhost:27017` |
| `MONGO_BANCO` | `auditoria` |
| `HTTP_ENDERECO` | `:8080` |
| `CATALOGO_ACOES` | `config/acoes.json` (na imagem: `/config/acoes.json`) |
| `FILTROS_EXECUCAO` | `config/filtros.json` (na imagem: `/config/filtros.json`) |
| `AUDITORIA_TOKEN_PUBLICACAO` | vazio = publicação **desligada**. Para ligar: mínimo 32 caracteres, diferente de `AUDITORIA_TOKEN_SERVICO` |
| `HTTP_ENDERECO_PUBLICACAO` | `:8081` (precisa ser diferente de `HTTP_ENDERECO`) |

## Pendências antes de produção

- **Execução**: definir as regras reais em `config/filtros.json`, o que cada ação dispara e quem aprova, e trocar `ExecutorEmLog` no `main.go`. O executor real precisa ser idempotente pelo `id`.
- **Distribuição**: definir **quem recebe** cada ação e **por qual canal** (SSE, WebSocket, push) e trocar `DistribuidorEmLog` no `main.go`.
- **Kafka do Dokploy**:
  - conferir se ele exige SASL/TLS. O leitor (`kafka-go`) hoje conecta sem autenticação; se exigir, falta configurar o `Dialer` com o mecanismo e o certificado;
  - criar o tópico `azimute.mensagens` lá, com a replicação que o cluster permitir.
- **Segurança**:
  - Cassandra e Mongo com usuário e senha (via variáveis do Dokploy);
  - trocar o `AUDITORIA_TOKEN_SERVICO` de produção periodicamente (mudar nas duas pontas ao mesmo tempo).
- **Tópico de erros (DLQ)**:
  - mensagens descartadas hoje vão só para o log;
  - um erro *permanente* do banco (dado que o banco nunca aceita) prende a partição: o consumidor tenta a mesma mensagem para sempre, com aviso no log.

  Os dois casos pedem um tópico de erros.
- **Vazão do Mongo com volume**: na carga de 100 mil, com a coleção já em 160 mil documentos, a projeção caiu para ~350/s. A máquina de teste estava dividida com outros ambientes, então é preciso medir de novo num ambiente dedicado. Se a queda se confirmar, revisar os 5 índices compostos e o *write concern*.
- **Cassandra em produção**: ajustar a replicação do keyspace (`NetworkTopologyStrategy`).
- **Deploy**: o repositório segue Git Flow. Trabalho em `feature/*` saindo da `develop`; a `main` é produção e só recebe release. Merge na `main` = deploy no Dokploy, quando a aplicação for ligada a ela.
- **Plataforma (gerenciador de processos)**: o lado que publica está na branch `feature/auditoria-por-servico` do backend, junto com a migration 094 (outbox). Lá, `AUDITORIA_KAFKA_BROKERS` aponta para o mesmo Kafka, e `AUDITORIA_URL` + `AUDITORIA_TOKEN_SERVICO` apontam para esta API pela rede interna.
