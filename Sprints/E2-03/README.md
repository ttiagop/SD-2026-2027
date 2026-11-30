# Sprint E2-03 — Comunicação Líder–Réplicas, Colocação e Escrita Replicada

Sistema distribuído de armazenamento cifrado com líder Discord + hub Pub/Sub sobre WebSocket (`tpf-lider`) e réplicas voluntárias autenticadas com Ed25519 (`tpf-replica`).

## Estrutura do Sprint

```text
Sprints/E2-03/
├── tpf-lider/      # Líder Discord (JDA), PubSubHub WebSocket, ReplicaRegistry, Placement, Catalog, ReplicationManager
└── tpf-replica/    # Serviço de réplica voluntária (ReplicaService, java.net.http.WebSocket, Ed25519)
```

---

## Como compilar, testar e lançar `N` réplicas

### 1. Compilar e correr os testes automatizados

Em **PowerShell (Windows)**:
```powershell
cd Sprints\E2-03\tpf-lider
.\mvnw.cmd test

cd ..\tpf-replica
.\mvnw.cmd test-compile
```

Em **Linux / macOS**:
```bash
cd Sprints/E2-03/tpf-lider && ./mvnw test
cd ../tpf-replica && ./mvnw test-compile
```

### 2. Lançar o Líder (`tpf-lider`)

Definir `DISCORD_TOKEN` e `DISCORD_GUILD_ID` (no ambiente ou num ficheiro `.env` em `tpf-lider/`):

```powershell
cd Sprints\E2-03\tpf-lider
$env:DISCORD_TOKEN = "<TOKEN_DO_BOT>"
$env:DISCORD_GUILD_ID = "<ID_DO_SERVIDOR>"
.\mvnw.cmd compile exec:java
```

O líder inicia o `PubSubHub` no porto `8765` (configurável com `-Dtpf.porto=8765`).

### 3. Lançar `N` Réplicas (`tpf-replica`)

1. No Discord, com uma conta que tenha o papel `admin-arquivo`, executar `/replica-token` uma vez por cada réplica nova a registar (a resposta é efémera, válida por 10 minutos e de uso único).
2. Abrir **um terminal por réplica** em `Sprints/E2-03/tpf-replica` e executar (no **1.º registo**, passar o token como 4.º argumento):

```powershell
# Réplica r1 (quota 10 MiB = 10485760 bytes)
.\mvnw.cmd compile exec:java "-Dexec.args=r1 ws://localhost:8765 10485760 <TOKEN_1>"

# Réplica r2
.\mvnw.cmd compile exec:java "-Dexec.args=r2 ws://localhost:8765 10485760 <TOKEN_2>"

# Réplica r3
.\mvnw.cmd compile exec:java "-Dexec.args=r3 ws://localhost:8765 10485760 <TOKEN_3>"
```

3. Nas **execuções seguintes** de uma réplica já registada (cujo par de chaves Ed25519 já existe em `dados-<id>/` e cuja chave pública consta em `replicas.txt`), omitir o token:

```powershell
.\mvnw.cmd compile exec:java "-Dexec.args=r1 ws://localhost:8765 10485760"
```

*(Opções de simulação de falhas para as Experiências 8 e 9: `-Dtpf.teste.ackHashErrado=true` e `-Dtpf.teste.ackIdFalso=r2`.)*

---

## Formato das Mensagens e Ficheiros

Todas as mensagens WebSocket são texto UTF-8 com campos separados por `;` e dados binários em Base64.

### 1. Registo, Autenticação e Controlo Pub/Sub

| Direção | Formato | Descrição |
| --- | --- | --- |
| Réplica → Hub | `OLA;<id>;<chavePublicaB64>;<token>` | 1.º registo: apresenta chave pública Ed25519 (X.509 em Base64) e token de uso único |
| Réplica → Hub | `OLA;<id>` | Ligações seguintes de réplica já presente em `replicas.txt` |
| Hub → Réplica | `DESAFIO;<nonceB64>` | Desafio com 32 bytes aleatórios (`SecureRandom`) em Base64, descartado após 1 tentativa |
| Réplica → Hub | `PROVA;<id>;<assinaturaB64>` | Assinatura Ed25519 sobre `"tpf-registo\|" + id + "\|" + nonceB64` (UTF-8) |
| Hub → Réplica | `OK;<id>` | Confirmação de transição da sessão para `AUTENTICADA` |
| Réplica → Hub | `SUB;<topico>` | Subscrição de tópico (`tpf-r-<id>` próprio ou `tpf-ctl`) |
| Réplica → Hub | `PUB;tpf-lider;<payload>` | Publicação da réplica para o líder (entregue em processo com o `id` autenticado da ligação) |

### 2. Tópicos e Mensagens de Aplicação

| Tópico | Emissor → Subscritor | Formato do Payload | Descrição |
| --- | --- | --- | --- |
| `tpf-r-<id>` | Líder → Réplica `<id>` | `STORE;<chunkId>;<hdrB64>;<binB64>` | Envia cabeçalho `.hdr` e conteúdo cifrado `.bin` (ambos em Base64) para gravação atómica |
| `tpf-ctl` | Líder → Todas as réplicas | *(difusão — sprints seguintes)* | Canal de controlo global |
| `tpf-lider` | Réplica → Líder | `HB;<id>;<usados>;<quota>` | Heartbeat periódico a cada `PERIODO_HB_MS` (2000 ms) com bytes ocupados e quota |
| `tpf-lider` | Réplica → Líder | `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` | Lista de `chunkId` presentes em `dados-<id>/` enviada após cada ligação |
| `tpf-lider` | Réplica → Líder | `ACK;<id>;<chunkId>;<sha256>` | Confirmação enviada **após** gravar `<chunkId>.bin` e `<chunkId>.hdr` com `ATOMIC_MOVE` |

### 3. Ficheiros Persistentes no Líder

- **`replicas.txt`** (reescrito atomicamente): `id;chavePublicaB64`
- **`catalogo.txt`** (reescrito atomicamente): `chunkId;lsnDe;lsnAte;tamanho;replicas;estado`
  - `replicas`: IDs separados por `,`
  - `estado`: `SELADO` ou `DURAVEL` (condição subreplicado derivada de `replicas.size() < R`)

---

## Sincronização entre Threads (Concorrência)

No processo do líder coexistem quatro fontes de execução concorrente:
1. **Threads de eventos JDA** (execução de comandos Discord `/registar`, `/rajada`, `/estado`, `/replica-token`, `/replica-remover` e mensagens em `#arquivo`);
2. **Threads de callbacks WebSocket** (`PubSubHub.onOpen`, `onMessage`, `onClose` — processamento de `OLA`, `PROVA`, `SUB`, `HB`, `INVENTARIO`, `ACK`);
3. **Temporizador de selagem** (`chunk-timer` em `ChunkManager`, que sela chunks por tempo e dispara `ReplicationManager.replicarChunk`);
4. **Temporizadores de monitorização e timeout** (`heartbeat-monitor` em `ReplicaRegistry` para `SUSPEITA_MS`/`MORTA_MS`, e `ack-timeout` em `ReplicationManager` para rondas após `ACK_TIMEOUT_MS`).

| Estrutura partilhada | Threads que acedem | Mecanismo de sincronização |
| --- | --- | --- |
| `PubSubHub` (`sessoes`, `subscricoes`, `tokens`, `chavesPublicas`) | WebSocket, JDA, `chunk-timer`, `ack-timeout` | `ConcurrentHashMap` para mapas concorrentes; `synchronized (sessao)` por ligação para a máquina de estados `NOVA → DESAFIADA → AUTENTICADA`; `synchronized (authLock)` para validação/consumo atómico do token e escrita atómica de `replicas.txt`. |
| `ReplicaRegistry` (`monitores` / `HeartbeatMonitor`) | WebSocket (`HB`, `ACK`), JDA (`/estado`, `/replica-remover`), `chunk-timer` (`reserveAndChoose`), `heartbeat-monitor`, `ack-timeout` (`libertar`, nova ronda) | Todos os métodos públicos de `ReplicaRegistry` são `synchronized` no monitor da instância, garantindo que `reserveAndChoose` avalia candidatos e incrementa `reservados` numa única operação atómica, e que `snapshot()` devolve registos imutáveis (`ReplicaSnapshot`). |
| `Catalog` (`entradas` e `catalogo.txt`) | `chunk-timer` / JDA (`adicionar`, `resumo`), WebSocket (`confirmar`), `ack-timeout` (`copias`) | Todos os métodos públicos de `Catalog` são `synchronized`, protegendo tanto o mapa em memória como a reescrita de `catalogo.txt` via `.tmp` + `ATOMIC_MOVE`. |
| `ReplicationManager` (`emCurso`, `pendentes`, `tentadas`) | `chunk-timer` / JDA (`replicarChunk`), WebSocket (`processarAck`), `ack-timeout` (`onTimeoutRonda`) | Bloco `synchronized (replicacaoLock)` protege o estado de cada replicação ativa, transições de ronda e cancelamento de tarefas de timeout. |
| `ArquivoLog` (`registos.log`, `eventos-lider.txt`) | Todas as threads | `registar` é `synchronized` (com `FileChannel.force(true)`); `registarEvento` usa `synchronized (eventosLock)`. |

---

## Resultados da Experiência 5 (`Placement.choose`, 10 000 chunks)

Medição direta sobre 10 000 `chunkId` distintos com 4 réplicas (`r8 = 8 MiB`, `r2 = 2 MiB`, `r4 = 4 MiB`, `r6 = 6 MiB`), sem reservas:

| $\alpha$ | `r8` (8 MiB) | `r2` (2 MiB) | `r4` (4 MiB) | `r6` (6 MiB) | Distribuição teórica |
| --- | --- | --- | --- | --- | --- |
| **1.0** | 39,39 % | 9,84 % | 20,73 % | 30,04 % | 40,0 % / 10,0 % / 20,0 % / 30,0 % |
| **0.0** | 25,09 % | 24,63 % | 25,21 % | 25,07 % | 25,0 % / 25,0 % / 25,0 % / 25,0 % |
| **2.0** | 52,54 % | 3,39 % | 13,64 % | 30,43 % | 53,3 % / 3,3 % / 13,3 % / 30,0 % |

---

## Questões de Reflexão

### 1. Porque é que o token é necessário, se a réplica já se autentica com Ed25519? O que acontece se um token for intercetado nos 10 minutos de validade?
A assinatura Ed25519 apenas prova que quem comunica possui a chave privada correspondente à chave pública apresentada (autenticação), mas qualquer máquina na rede pode gerar o seu próprio par de chaves Ed25519. O token de uso único (gerado por um administrador com o papel `admin-arquivo` e entregue fora de banda) resolve o problema de **autorização** no 1.º registo, garantindo que apenas réplicas autorizadas pelo administrador entram em `replicas.txt`.
- Se o token for intercetado **depois** de a réplica legítima já se ter registado, o token já foi consumido e apagado, pelo que a tentativa falha imediatamente.
- Se o token for intercetado dentro dos 10 minutos **antes** de a réplica legítima o usar, o intruso consegue registar-se primeiro com a sua chave pública (consumindo o token). Contudo, assim que a réplica legítima tentar arrancar, o registo falha por o token já ter sido gasto, denunciando de imediato a intrusão para o administrador revogar a réplica intrusa com `/replica-remover <id>`. Além disso, como as réplicas recebem apenas bytes cifrados (e nunca a `MasterKey` nem o catálogo), não há exposição de dados em claro.

### 2. Porque é que a réplica assina o `id` e um prefixo juntamente com o nonce, e não apenas o nonce?
Por duas razões de segurança criptográfica:
1. **Separação de contextos (*domain separation*) pelo prefixo `"tpf-registo|"`:** a mesma chave privada Ed25519 da réplica poderá ser usada noutros protocolos (por exemplo, desafios de posse `POSSE?` em sprints seguintes). O prefixo garante que uma assinatura produzida noutro contexto nunca pode ser reutilizada como `PROVA` de autenticação.
2. **Vinculação de identidade pelo `id`:** incluir o `id` nos bytes assinados liga matematicamente a assinatura àquela identidade específica, evitando ambiguidade ou troca de `id` entre o `OLA` e a `PROVA`.

### 3. Porque é que a escolha e a reserva têm de acontecer na mesma secção sincronizada? Dê um exemplo de execução que falharia sem isso.
Porque ler o espaço livre (`choose`) e descontar o espaço reservado (`reservados += tamanho`) formam uma operação composta *check-then-act*. Sem estarem na mesma secção `synchronized` em `ReplicaRegistry.reserveAndChoose`, ocorreria uma condição de corrida:
- **Exemplo:** supondo uma réplica `r1` com `140 KiB` livres, margem `MARGEM_BYTES = 64 KiB` e dois chunks (`C1` e `C2`) de `64 KiB` selados simultaneamente em duas threads (`T1` e `T2`). Apenas um chunk cabe respeitando a margem (`140 >= 64 + 64`, ficando `76 KiB` livres; para o segundo `76 < 128`). Sem a mesma secção sincronizada, `T1` e `T2` poderiam ler ambas `livre = 140 KiB` antes de qualquer uma incrementar `reservados`, escolhendo ambas `r1` e violando a margem/quota da réplica.

### 4. Porque é que a durabilidade exige um mínimo absoluto (`W_MIN`) e também a maioria de R? O que muda com `R = 5`? Que risco se corre com W = 1, e que custo teria exigir R confirmações?
- **`W_MIN = 2` e maioria (`⌊R/2⌋ + 1`):** `W_MIN = 2` garante que mesmo para valores pequenos de `R` nunca se considera um chunk durável com uma única cópia externa; já `⌊R/2⌋ + 1` faz a tolerância a falhas escalar com `R`.
- **Com `R = 5`:** o número de `ACK` exigidos passa de `2` para `max(2, ⌊5/2⌋ + 1) = 3`, permitindo tolerar a falha simultânea de 2 réplicas confirmadas sem perder o chunk.
- **Risco de `W = 1`:** bastaria uma única réplica confirmar antes de marcar `DURAVEL`; se essa réplica falhasse (juntamente com o disco do líder), os dados perdiam-se por ausência de redundância entre réplicas.
- **Custo de exigir `R` confirmações (`W = R`):** penaliza a disponibilidade e a latência de escrita — bastaria 1 réplica das `R` estar lenta ou desligada para bloquear indefinidamente a transição para `DURAVEL`.

### 5. Num sistema com vários escritores, uma maioria serve para garantir consistência (quórum). Porque é que aqui não há esse problema? Pense em chunks imutáveis, identificados pelo hash, e num único líder.
Num sistema multi-escritor, quóruns de escrita/leitura (`W + R_leitura > N`) servem para intersetar réplicas e descobrir qual é a versão mais recente de um dado mutável. Aqui esse problema não existe por dois motivos:
1. **Líder único:** apenas o `LeaderBot` atribui LSNs, sela chunks e atualiza o catálogo, pelo que não há escritas concorrentes conflituosas.
2. **Chunks imutáveis endereçados pelo conteúdo (`chunkId = SHA-256`):** depois de selado, um chunk nunca é modificado; duas escritas do mesmo `chunkId` contêm garantidamente exatamente os mesmos bytes. Assim, a maioria serve aqui exclusivamente para **durabilidade e tolerância a falhas**.

### 6. Qual é o efeito de α na distribuição? Com α = 0, o espaço livre ainda influencia a escolha de alguma forma?
Na pontuação `livre^α / -ln(u)`, $\alpha$ controla a sensibilidade da escolha ao espaço livre:
- Com $\alpha = 1$, a probabilidade de uma réplica ser escolhida é diretamente proporcional ao seu espaço livre (ex.: 40 % para 8 MiB vs. 10 % para 2 MiB).
- Com $\alpha > 1$ (ex.: $\alpha = 2$), concentra ainda mais os chunks nas réplicas com maior espaço livre ($\approx 53,3\,\%$ para 8 MiB vs. $\approx 3,3\,\%$ para 2 MiB).
- Com $\alpha = 0$, o peso `livre^0 = 1` torna-se igual em todas as réplicas elegíveis (~25 % cada). **Ainda assim, o espaço livre continua a influenciar a escolha** através do filtro de elegibilidade inicial (`livre >= tamanho + MARGEM_BYTES`), que exclui réplicas sem espaço suficiente antes do cálculo da pontuação.

### 7. Porque é que a réplica só pode enviar `ACK` depois de gravar os ficheiros com `ATOMIC_MOVE`?
Porque o `ACK` é o compromisso de persistência perante o líder:
- Se a réplica enviasse `ACK` **antes** de terminar a escrita em disco e crashasse logo a seguir, o líder poderia promover o chunk a `DURAVEL` contando com uma cópia inexistente.
- Se gravasse diretamente no destino sem `.tmp` + `ATOMIC_MOVE`, uma falha a meio da escrita deixaria um ficheiro `.bin` ou `.hdr` truncado/corrompido. Com escrita em `.tmp` seguida de `ATOMIC_MOVE` e envio do `ACK` apenas no fim, o ficheiro final ou existe íntegro e completo quando o `ACK` chega ao líder, ou não existe.

### 8. Porque é que o líder usa o id autenticado da ligação, e não o `<id>` escrito no `ACK`?
Porque o conteúdo textual de `PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>` é construído pela própria réplica e não é confiável por si só: uma réplica maliciosa (ou defeituosa) autenticada como `r1` poderia enviar `ACK;r1;...` seguido de `ACK;r2;...`, falsificando confirmações em nome de outras réplicas e levando o líder a marcar um chunk como `DURAVEL` (e com `R` cópias) quando na realidade apenas uma réplica o guardou. Ao exigir que o `<id>` da mensagem coincida com o `id` autenticado na sessão WebSocket por Ed25519 (e que essa réplica esteja pendente para esse chunk), essa falsificação é rejeitada (`ACK-REJEITADO`).

