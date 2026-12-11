# Sprint E2-04 — Manutenção da Replicação, Manifesto e Recuperação

Continuação do E2-03. O líder passa a **manter** as R cópias de cada chunk ao longo do tempo (reconciliador), a **verificar** que as réplicas guardam de facto os bytes (desafios de posse), a **replicar o catálogo** como manifesto cifrado e versionado, e a **recuperar** os registos a partir das réplicas, quer com o líder a funcionar (`/recuperar`), quer depois de perder o disco (`recuperarTudo`). As réplicas continuam a guardar apenas texto cifrado e nunca decifram nada.

```text
Sprints/E2-04/
├── tpf-lider/     # líder: LeaderBot (Discord), LiderConsola (sem Discord), Reconciler, Recovery, ArquivoCheck, ...
├── tpf-replica/   # réplica: ReplicaService (FETCH, DELETE, MANIFESTO, MANIFESTO?, INVENTARIO?, POSSE?)
└── resultados/    # relatórios do ArquivoCheck de cada ensaio
```

## Classes novas e alteradas

| Classe | Projeto | O que faz neste sprint |
| --- | --- | --- |
| `Reconciler` (nova) | líder | Ronda a cada `RECONCILIACAO_MS`: repara subreplicados, remove excesso, desafia a posse, publica o manifesto; trata os `INVENTARIO` espontâneos |
| `Recovery` (nova) | líder | `pedirChunk` (FETCH com verificação do hash **antes** de decifrar), `recuperar(de, ate)` e `recuperarTudo()` |
| `Desafios` (nova) | líder | Pré-calcula 8 desafios por chunk na selagem e guarda-os em `desafios.txt`; cada desafio só se usa uma vez |
| `Pedidos` (nova) | líder | Associa as respostas `DATA`, `POSSE`, `INVENTARIO`, `MANIFESTO` ao pedido que as originou (campo `<pedido>`) |
| `ArquivoCheck` (nova) | líder | Ferramenta de análise com as seis secções do enunciado |
| `Lider`, `Comandos`, `LiderConsola` (novas) | líder | Montagem dos componentes (partilhada pelo Discord e pela consola), lógica dos comandos, e um modo consola para testes e ensaios |
| `Catalog` | líder | `paraManifesto`/`deManifesto`, `adicionarReplica`, `removerReplica`, `chunksEntre`, `copiasNaoMortas`, contador de alterações |
| `ReplicaRegistry`, `HeartbeatMonitor` | líder | Versão do manifesto no HB, tempo de resposta estimado, eventos `SUSPEITA`/`MORTA`/`REGRESSO`, pré-registo no arranque |
| `ReplicationManager` | líder | R dinâmico (`/config r`), reparações pelo mesmo caminho do `ACK`, encaminhamento das respostas novas |
| `ChunkManager`, `ChunkCrypto`, `ArquivoLog` | líder | Desafios na selagem; leitura de `selados/`; falhas 2 e 6; reescrita atómica do log na recuperação |
| `BotListener`, `LeaderBot` | líder | `/recuperar`, `/config r`, `/estado` completos; `/rajada` passa a exigir `admin-arquivo` |
| `ReplicaService`, `Wire` | réplica | Novas mensagens; HB com a versão do manifesto; envios serializados; falha 3 |

---

## Como compilar e executar (Windows, PowerShell)

Pré-requisitos: Java 17 ou superior. O Maven Wrapper (`mvnw.cmd`) descarrega o Maven e as bibliotecas na primeira execução.

### 1. Compilar

```powershell
cd Sprints\E2-04\tpf-lider
.\mvnw.cmd -q compile
cd ..\tpf-replica
.\mvnw.cmd -q compile
```

### 2. Líder com Discord (apresentação)

```powershell
cd Sprints\E2-04\tpf-lider
$env:DISCORD_TOKEN = "<token do bot>"          # nunca no repositório
$env:DISCORD_GUILD_ID = "<id do servidor>"
.\mvnw.cmd -q exec:java
```

O líder escreve `PID do lider: <n>` e `Lider pronto: hub no porto 8765`. Se `master.key` existir e `catalogo.txt` não existir, faz primeiro a **recuperação total** (pode demorar até ~50 s: espera que as réplicas se liguem e recolhe manifestos e inventários) e só depois liga ao Discord.

### 3. Líder sem Discord (testes e ensaios)

```powershell
.\mvnw.cmd -q exec:java "-Dexec.mainClass=tpf.LiderConsola"
```

Comandos escritos na consola: `registar <texto>`, `rajada <n> <intervaloMs>`, `estado`, `recuperar <de> <ate>`, `config r <n>`, `replica-token`, `replica-remover <id>`, `sair`.

### 4. Réplicas

```powershell
cd Sprints\E2-04\tpf-replica
# 1.º arranque de cada réplica: token obtido com /replica-token (ou replica-token na consola)
.\mvnw.cmd -q exec:java "-Dexec.args=A ws://<IP do líder>:8765 8388608 <token>"
# arranques seguintes (a chave Ed25519 já está em dados-A/):
.\mvnw.cmd -q exec:java "-Dexec.args=A ws://<IP do líder>:8765 8388608"
```

Quotas dos ensaios: A = 8388608 (8 MB), B = 2097152 (2 MB), C = 4194304 (4 MB), D = 6291456 (6 MB), E = 10485760 (10 MB).

### 5. Execução distribuída (apresentação: réplicas nos computadores do grupo)

1. Todos os computadores ligados à **mesma rede**. As redes Wi-Fi da escola costumam isolar os clientes entre si; um **hotspot de telemóvel** evita esse problema.
2. No computador do líder, ver o IP com `ipconfig` (ex.: `192.168.43.20`) e permitir o Java na firewall quando o Windows perguntar (redes **privadas**), ou abrir o porto: `New-NetFirewallRule -DisplayName "tpf-hub" -Direction Inbound -Protocol TCP -LocalPort 8765 -Action Allow` (PowerShell como administrador).
3. Cada colega arranca a sua réplica com `ws://<IP do líder>:8765`, numa pasta própria (a pasta `dados-<id>` guarda a chave da réplica e os chunks).
4. Para o `ArquivoCheck`, copiar no fim as pastas `dados-<id>` e os `eventos-<id>.txt` de cada colega para o computador do líder.

### 6. Provocar falhas e analisar

* Terminar um processo **sem lhe dar oportunidade de reagir** (equivalente a `kill -9`): `taskkill /F /PID <pid>`, com o PID que o próprio processo escreveu ao arrancar. Registar o instante para o `ArquivoCheck`: `Add-Content falhas.txt "A;$([DateTimeOffset]::Now.ToUnixTimeMilliseconds())"`. O Ctrl+C **não serve** para o ensaio 11(e): corre o encerramento ordenado do líder, que sela o chunk aberto.
* Suspender e retomar (falha 4): no Linux/WSL, `kill -STOP <pid>` e `kill -CONT <pid>`; no Windows, `Suspend-Process`/`Resume-Process` não existem no PowerShell 5, usa-se o PsSuspend da Sysinternals.
* Perda do disco do líder: copiar `registos.log` e `eventos-lider.txt` para `referencia\` (execução de referência) e apagar tudo o resto exceto `master.key` e `replicas.txt`.
* Análise (a partir da pasta onde estão as pastas `lider` e das réplicas):

```powershell
cd Sprints\E2-04\tpf-lider
.\mvnw.cmd -q exec:java "-Dexec.mainClass=tpf.ArquivoCheck" "-Dexec.args=<pastaLider> <pastaA> <pastaB> <pastaC> <pastaD> falhas.txt"
```

O relatório fica em `<pastaLider>\relatorio-arquivo.txt`.

### 7. Falhas injetadas

Cada falha ativa-se com `-Dtpf.teste.falha=<n>` no processo indicado (`0` ou ausente = código correto):

| n | Processo | Efeito |
| --- | --- | --- |
| 1 | líder | reserva de espaço desativada (`reservados` sempre 0) |
| 2 | líder | `chunkId` calculado sobre o texto em claro |
| 3 | réplica | `ACK` antes de gravar o chunk, terminando logo a seguir |
| 4 | líder | o reconciliador conta só as cópias em réplicas `VIVA` |
| 5 | líder | `recuperarTudo` aceita o primeiro manifesto recebido |
| 6 | líder | nonce fixo, 12 bytes a zero, em todos os chunks |

---

## Parâmetros

| Constante | Valor | Propriedade |
| --- | --- | --- |
| `RECONCILIACAO_MS` | 5000 | `tpf.reconciliacao` |
| `MANIFESTO_MS` | **10000** | `tpf.manifesto` |
| `ESPERA_MANIFESTO_MS` | 10000 | `tpf.esperaManifesto` |
| `REPARACOES_POR_RONDA` | 20 | `tpf.reparacoes` |
| `DESAFIOS_POR_CHUNK` / `DESAFIO_BYTES` | 8 / 1024 | — |
| `MORTA_MS` | 30000 | `tpf.morta` (Enquadramento do trabalho; na E2-03 estava 10000) |
| `SUSPEITA_MS` | 6000 (3 × `PERIODO_HB_MS`) | `tpf.suspeitaMs` |
| restantes (`R`, `W`, `ALFA`, `PERIODO_HB_MS`, `ACK_TIMEOUT_MS`, `SELAGEM_MS`, ...) | como na E2-03 | |

**Porquê `MANIFESTO_MS` = 10 s.** O reconciliador verifica a cada ronda (5 s) se o catálogo mudou, mas só publica um manifesto novo se tiverem passado pelo menos `MANIFESTO_MS` desde o anterior. Com 10 s, o manifesto mais recente fica no máximo ~15 s atrás do catálogo, a mesma ordem de grandeza da janela de durabilidade (~9 s), e durante uma rajada (o catálogo muda em todas as rondas) envia-se um manifesto a cada 10 s, e não a cada 5 s: cada manifesto vai para **todas** as réplicas vivas e cresce com o número de chunks. Valores maiores poupariam tráfego mas aumentariam o que a recuperação total tem de reconstruir só a partir dos inventários; valores menores quase não reduzem o risco, porque os chunks mais recentes também são recuperados pelos inventários (ver *Decisões*).

## Mensagens novas

| Mensagem | Sentido |
| --- | --- |
| `FETCH;<pedido>;<chunkId>` | líder → `tpf-r-<id>` |
| `DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | réplica → `tpf-lider` |
| `DELETE;<chunkId>` | líder → `tpf-r-<id>` |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | líder → `tpf-r-<id>` e réplica → `tpf-lider` (resposta) |
| `MANIFESTO?;<pedido>` | líder → `tpf-ctl` |
| `INVENTARIO?;<pedido>` | líder → `tpf-ctl` |
| `INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,...` | réplica → `tpf-lider` (`<pedido>` = `0` quando espontâneo, depois de cada ligação) |
| `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` | líder → `tpf-r-<id>` |
| `POSSE;<replica>;<pedido>;<sha256(nonce ‖ bytes)>` | réplica → `tpf-lider` |
| `HB;<replica>;<usados>;<quota>;<versaoManifesto>` | réplica → `tpf-lider` (a versão é o campo novo) |

O hub só entrega ao líder mensagens em `tpf-lider`, com o id autenticado da ligação; o líder rejeita `DATA`, `POSSE` e `INVENTARIO` cujo campo `<replica>` não coincida com esse id.

## Formato do manifesto

Texto UTF-8, completado com zeros até um múltiplo de `PAD_BYTES` e cifrado com `ChunkCrypto.seal` (HKDF com salt próprio, AES-256-GCM, o mesmo `aad`); o seu `chunkId` é o SHA-256 do texto cifrado.

```text
TPF-MANIFESTO;<versao>;<nChunks>
<chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replicas>;<estado>     (uma linha por chunk, como catalogo.txt)
```

A **versão vai dentro do texto cifrado**. O campo `<versao>` da mensagem não é autenticado: uma réplica podia anunciar um manifesto antigo com um número alto. Na recuperação, o líder só aceita um manifesto se o hash coincidir, se autenticar com a master key e se a versão de dentro for igual à anunciada; escolhe a mais alta dessas. A versão é persistida em `manifesto-versao.txt`; depois de uma recuperação total passa a ser a mais alta vista, para que as réplicas aceitem os manifestos seguintes.

A réplica guarda `manifesto.bin` (os bytes cifrados) e `manifesto.hdr` (`versao;chunkId;versaoChave;salt;nonce`), ambos por ficheiro temporário + `ATOMIC_MOVE`, só se a versão for superior à que tem; anuncia a versão no `HB`.

---

## Funcionamento

### Reconciliador (`Reconciler.ronda`, a cada 5 s, thread `reconciliador`)

1. **Estados** — `ReplicaRegistry` passa a réplica a `SUSPEITA` sem HB durante 6 s e a `MORTA` sem HB durante 30 s (eventos `SUSPEITA`, `MORTA`, `REGRESSO`). Quando uma réplica fica `MORTA`, as suas cópias saem do catálogo (como na Figura 4 em t = 50).
2. **`repararSubreplicados()`** — para cada chunk sem escrita em curso, conta as cópias em réplicas não `MORTA` (`Catalog.copiasNaoMortas`). Com menos de R: `SUBREPLICADO`, fila de prioridade por número de cópias; até 20 reparações por ronda; destino com `reserveAndChoose` excluindo quem já tem o chunk; bytes de `selados/` ou, se lá não estiverem, `FETCH` a uma réplica viva **com verificação do hash e da tag GCM antes de reenviar**; `STORE`; `REPARACAO;<chunk>;<origem>;<destino>`. O `ACK` segue o mesmo caminho da escrita (`ReplicationManager.processarAck`).
3. **`removerExcesso()`** — com mais de R cópias: `EXCESSO`; `DELETE` às réplicas `VIVA` com menos espaço livre até restarem R; `REMOVIDO`.
4. **`desafiarPosse()`** — um `POSSE?` por ronda, a uma réplica viva e a um chunk escolhidos ao acaso, com um desafio por usar. Resposta errada ou ausente em 4 s: `POSSE_FALHOU`, a cópia sai do catálogo e pede-se à réplica que a apague; a reparação vem na ronda seguinte.
5. **`publicarManifesto()`** — se o catálogo mudou e passaram 10 s desde o último: versão + 1, cifra, `MANIFESTO` a todas as réplicas vivas. Uma réplica que anuncie no HB uma versão inferior à atual recebe a atual.

`onInventario(replica, ids)` (em cada `INVENTARIO` espontâneo): cópias de chunks conhecidos que não estavam registadas voltam a contar; chunks que o catálogo não conhece recebem `DELETE`; cópias que o catálogo atribuía à réplica e que ela já não tem saem do catálogo.

### Recuperação parcial (`/recuperar <de> <ate>`)

`Catalog.chunksEntre` → para cada chunk, `pedirChunk`: réplicas não `MORTA` que o têm, ordenadas pelo tempo de resposta estimado dos últimos heartbeats (média móvel do atraso de cada HB face ao período); `FETCH` à primeira; espera `DATA` até 4 s; **SHA-256(dados) = chunkId antes de decifrar**; depois `ChunkCrypto.open` (versão de chave, `aad`, tag GCM). Hash ou autenticação falhados: `INTEGRIDADE;<chunk>;<replica>`, a cópia sai do catálogo e é apagada (o reconciliador repõe-na), e tenta-se a réplica seguinte; sem resposta, passa-se à seguinte sem `INTEGRIDADE`. Os registos são filtrados e ordenados por LSN. Não se lê `selados/` nem `registos.log`.

### Recuperação total (`recuperarTudo`, no arranque sem `catalogo.txt`)

1. Espera que as réplicas de `replicas.txt` se autentiquem (até 35 s: as réplicas voltam a ligar-se com espera exponencial até 30 s).
2. `MANIFESTO?` em `tpf-ctl`, repetido a cada 2 s durante `ESPERA_MANIFESTO_MS`; uma resposta por réplica.
3. Para cada manifesto: hash, autenticação, versão de dentro = versão anunciada; escolhe a **mais alta** (`MANIFESTO_ESCOLHIDO`; as outras `MANIFESTO_IGNORADO` ou `MANIFESTO_IGUAL`).
4. `deManifesto` → catálogo. `INVENTARIO?` em `tpf-ctl`: o inventário de cada réplica que responde corrige as cópias que o catálogo lhe atribui.
5. Chunks que alguma réplica tem e que o manifesto não conhece (selados depois da última versão publicada) são pedidos e só entram no catálogo se **autenticarem com a master key** (`CHUNK_POSTERIOR`).
6. Todos os chunks são pedidos, verificados e decifrados; os desafios de posse são gerados de novo; `registos.log` e `catalogo.txt` são reescritos de forma atómica; a numeração retoma no LSN seguinte; `RECUPERADO;<de>;<ate>;<n>`.

Perdem-se os registos que estavam no chunk aberto e os selados que nenhuma réplica chegou a gravar: a janela de durabilidade (`SELAGEM_MS` + `ACK_TIMEOUT_MS` ≈ 9 s).

## Decisões e desvios justificados

* **Chunks posteriores ao manifesto na recuperação total.** O enunciado manda aplicar `onInventario` aos inventários, que apaga chunks desconhecidos. Na recuperação, isso apagaria chunks **duráveis** selados depois da última versão publicada do manifesto (até ~15 s de escritas). Em vez disso, esses chunks são pedidos e incorporados se autenticarem com a master key; uma réplica não consegue fabricar um chunk que autentique, por isso isto não abre a porta a dados forjados. Em funcionamento normal, chunks desconhecidos continuam a ser apagados.
* **Cópias de réplicas `MORTA` saem do catálogo** (e voltam pelo `INVENTARIO` se a réplica regressar). Assim o catálogo descreve o que existe e o `ArquivoCheck` compara-o diretamente com as pastas.
* **`POSSE_FALHOU` e `INTEGRIDADE` também pedem `DELETE`** da cópia má, para libertar o espaço e para que o inventário seguinte não a volte a contar.
* **Pré-registo no arranque**: as réplicas de `replicas.txt` contam como vivas até 30 s sem HB, com quota desconhecida (não recebem chunks novos até ao primeiro HB). Sem isto, o líder reiniciado reparava tudo logo na primeira ronda.
* **Tempo de resposta "pelos últimos heartbeats"**: o HB é unidirecional, por isso usa-se a média móvel do atraso de cada HB em relação ao período esperado (2 s). Uma réplica sobrecarregada ou numa rede lenta envia HB com atraso e fica no fim da fila.
* **Envios serializados na réplica**: o cliente `java.net.http.WebSocket` recusa um envio enquanto o anterior não terminou; com a thread dos HB e a das respostas (`DATA` com ~90 KB) a enviar em paralelo, isso acontecia. `ReplicaService.enviar` serializa e espera cada envio.
* **`/rajada` passa a exigir `admin-arquivo`**, como diz o enunciado do trabalho (na E2-03 não era verificado). Para encher as quotas em minutos no ensaio 11(b), `-Dtpf.rajadaBytes=<b>` alonga cada registo sintético.

## Concorrência

No processo do líder passam a existir quatro fontes de concorrência sobre o catálogo e o registo de réplicas: o **reconciliador** (thread `reconciliador`), o processamento de `ACK`/`INVENTARIO`/`POSSE`/`DATA` nas **threads do hub** (callbacks do WebSocket), a **selagem** (`chunk-timer` e threads do Discord/consola que registam) e a **recuperação** (thread do comando `/recuperar`, ou a thread principal no arranque). Há ainda os temporizadores `heartbeat-monitor` e `ack-timeout`, já existentes.

| Estrutura partilhada | Quem acede | Sincronização |
| --- | --- | --- |
| `Catalog` (mapa de entradas, `catalogo.txt`, contador de alterações) | reconciliador, hub (`ACK`, `INVENTARIO`), selagem, recuperação, `/estado` | todos os métodos `synchronized` no monitor do catálogo; cada alteração reescreve `catalogo.txt` (`.tmp` + `ATOMIC_MOVE`) dentro da mesma secção; quem percorre o catálogo usa `todas()`, uma **cópia** tirada numa única secção sincronizada, e nunca segura o monitor do catálogo enquanto chama o registo de réplicas |
| `ReplicaRegistry` / `HeartbeatMonitor` (estado, quota, usados, reservados) | hub (`HB`, `ACK`), selagem e reconciliador (`reserveAndChoose`), `heartbeat-monitor`, recuperação (`ordenarPorResposta`) | todos os métodos `synchronized`; `reserveAndChoose` escolhe e reserva na mesma secção, por isso duas chamadas simultâneas (selagem e reparação) nunca contam o mesmo espaço livre duas vezes |
| `ReplicationManager.emCurso` (escritas e reparações a decorrer, reservas pendentes) | selagem, reconciliador (`enviarReparacao`, `emCurso`), hub (`processarAck`), `ack-timeout` | `synchronized (replicacaoLock)`; a ordem é sempre `replicacaoLock` → registo/catálogo, nunca o inverso |
| `Pedidos` (respostas esperadas) | reconciliador e recuperação (registam), hub (entrega) | `ConcurrentHashMap`; cada pedido é completado uma só vez (`CompletableFuture`/`AtomicBoolean`) e removido no fim do prazo, descartando respostas atrasadas |
| `Desafios` (`desafios.txt`, usados) | selagem (`gerar`), reconciliador (`proximo`), recuperação | métodos `synchronized`; `proximo` marca o desafio como usado antes de o devolver |
| `ArquivoLog` (`registos.log`, último LSN) | Discord/consola, rajadas, recuperação total (`substituirLog`) | métodos `synchronized`; `substituirLog` fecha o canal, troca o ficheiro atomicamente e reabre-o na mesma secção |
| Versão do manifesto | reconciliador, recuperação | métodos `synchronized` do `Reconciler` |

**Como se evita que o reconciliador leia o catálogo a meio de um `ACK`.** O `ACK` é tratado inteiramente dentro de `replicacaoLock`: confirma a reserva, acrescenta a réplica ao catálogo (`Catalog.confirmar`, atómico) e só então retira o chunk de `emCurso`. O reconciliador (i) salta qualquer chunk que esteja em `emCurso` e (ii) lê as cópias com uma única chamada sincronizada (`copiasNaoMortas` → `copias`). Assim nunca vê um chunk "a meio": ou a escrita ainda está em curso (e não lhe toca), ou o catálogo já tem a cópia confirmada. Sem isto, podia contar 2 cópias de um chunk cujo terceiro `ACK` estava a chegar, escolher uma 4.ª réplica, gastar tráfego e espaço numa cópia inútil e, na ronda seguinte, ter de a apagar como excesso.

---

## Ensaios

Executados com o código final, todos os processos na mesma máquina (Linux, Java 21), com o líder em modo consola (`LiderConsola`, os mesmos componentes do `LeaderBot` sem a ligação ao Discord) e quatro réplicas A, B, C, D com quotas de 8, 2, 4 e 6 MB, R = 3, W = 2, α = 1, salvo indicação. As falhas foram provocadas com `kill -9` (instante anotado em `falhas.txt`), `kill -STOP` e `kill -CONT`. Os relatórios do `ArquivoCheck` estão em `resultados/`.

**11(a) — Figura 4.** 90 registos em 15 s → 3 chunks com 3 cópias. A terminada: `MORTA` 30,0 s depois, primeira `REPARACAO` a +32,1 s, os 3 chunks repostos (B, que tinha menos espaço, recebeu dois). Mais 5 registos e líder terminado antes de `SELAGEM_MS`; disco apagado exceto `master.key` e `replicas.txt`. O novo líder recebeu v4 de B, C e D e **v1 de A** (A regressou durante a recuperação): `MANIFESTO_IGNORADO A;v1`, `MANIFESTO_ESCOLHIDO v4`, `RECUPERADO 1;90;90`. Com A de volta, cada chunk ficou com 4 cópias: `EXCESSO` e `DELETE` dos três chunks **em B**, a réplica com menos espaço livre, ficando A, C e D, como na figura em t = 63. `ArquivoCheck`: LSN 91–95 em falta, todos "nunca selados" (chunk aberto); 0 registos duráveis perdidos; 3 chunks com exatamente 3 cópias, catálogo igual às pastas; 0 texto em claro.

**11(b) — colocação.** `-Dtpf.rajadaBytes=4000` (registos de 4 KB, para encher as quotas em minutos), `/rajada 400 50` repetida até ao primeiro `SUBREPLICADO`, ocupação registada a cada 10 s:

| α | Volume selado até ao 1.º `SUBREPLICADO` | Ocupação relativa nesse instante (A / B / C / D) | Desvio-padrão nesse instante | Desvio-padrão no fim |
| --- | --- | --- | --- | --- |
| 0 | 4,95 MB (72 s) | 53 / 97 / 98 / 75 % | 18,3 pp | 13,7 pp |
| 1 | 5,57 MB (79 s) | 62 / 97 / 92 / 73 % | 13,8 pp | 8,0 pp |
| 2 | 5,85 MB (83 s) | 71 / 97 / 98 / 91 % | 11,0 pp | 8,9 pp |

Com α = 0 todas as réplicas elegíveis valem o mesmo, por isso B (2 MB) recebe tantos chunks como A (8 MB) e enche primeiro, em termos relativos; o primeiro `SUBREPLICADO` surge com menos volume guardado. Com α = 1 a probabilidade é proporcional ao espaço livre e a ocupação relativa aproxima-se; α = 2 favorece ainda mais as réplicas com mais espaço e, aqui, ainda guardou um pouco mais antes do primeiro `SUBREPLICADO`. Com quatro réplicas e R = 3, cada chunk só pode "deixar de fora" uma réplica, o que limita o efeito de α: B entra em quase todos os chunks até encher, qualquer que seja α.

**11(c) — falha de uma réplica durante `/rajada 300 100`**, três vezes, regresso 60 s depois:

| Réplica | `MORTA` após a falha | 1.ª `REPARACAO` após a falha | Duração (`MORTA` → último `ACK`) | Chunks reparados | Removidos por excesso no regresso |
| --- | --- | --- | --- | --- | --- |
| A | 28,7 s | 31,8 s | 3,1 s | 2 | 2 (todos em B) |
| C | 29,7 s | 33,9 s | 4,2 s | 7 | 8 (todos em B) |
| D | 29,7 s | 30,9 s | 1,3 s | 14 | 14 (todos em B) |

A `MORTA` surge 30 s depois do **último HB** (que foi até 2 s antes da falha, por isso entre 28 e 30 s depois da falha) e a reparação começa na ronda seguinte do reconciliador (até 5 s depois): dentro da janela prevista, [t_hb + 30 s, t_hb + 35 s]. A duração depende de quantos chunks a réplica tinha (todos couberam numa ronda, até 20) e de os bytes estarem em `selados/` (aqui estavam sempre). No regresso, o `INVENTARIO` voltou a contar as cópias da réplica e o excesso foi removido sempre de B, a réplica com menos espaço livre. No fim: 19 chunks, todos com exatamente 3 cópias.

**11(d) — alteração de R.** Com `-Dtpf.rajadaBytes=2000` e 300 registos (17 chunks): `/config r 2` convergiu em **4,8 s** (10 `DELETE`), `/config r 4` em **3,9 s** (reparações para a 4.ª réplica), `/config r 3` em **2,9 s**: uma ronda do reconciliador em cada caso. A réplica E (10 MB) juntou-se com token e 200 registos depois recebeu **7 dos 7 chunks novos (100 %)**: tinha muito mais espaço livre do que as outras, e com α = 1 e R = 3 entre cinco réplicas fica quase sempre entre as três primeiras.

**11(e) — falha do líder durante `/rajada 300 100`**, apagamento total e recuperação. No instante da falha, o chunk aberto tinha os LSN 261 em diante; o `ArquivoCheck` encontrou **23 LSN em falta (261–283), todos "nunca selados"**, 0 selados sem `DURAVEL` e **0 registos duráveis perdidos**. O manifesto escolhido foi o v3, mas o chunk com os LSN 211–260 já era durável e ainda não constava de nenhum manifesto: foi recuperado pelos inventários (`CHUNK_POSTERIOR`). Sem isso, esses 50 registos duráveis ter-se-iam perdido (ver *Decisões*). `RECUPERADO 1;260;260`, retoma no LSN 261.
*Variante:* `manifesto.bin`/`.hdr` de B substituídos por uma cópia de v1 guardada no início. Respostas: A, C, D com v4 e B com v1 → `MANIFESTO_IGNORADO B;v1`, `MANIFESTO_ESCOLHIDO v4`.

**11(f) — adulteração** (`-Dtpf.rajadaBytes=2000`, 300 registos, 10 chunks): um byte alterado num `.bin` de B, dois `.bin` de C trocados, três `.bin` de D apagados.
* *Com o líder a funcionar* (`/recuperar 1 300` e três minutos de espera): o `/recuperar` leu cada chunk da réplica mais rápida (A, intacta) e não detetou nada; em três minutos, os 36 desafios de posse (um por ronda, ao acaso entre ~30 cópias) só apanharam **uma** das seis cópias más: C, chunk trocado, `POSSE_FALHOU ... sem-resposta` a +68,7 s (o intervalo pedido já não existia no ficheiro trocado, mais pequeno), cópia apagada e reparada 1 s depois. As restantes ficaram por detetar: o `ArquivoCheck` mostrou 2 cópias com hash errado e 4 chunks em que o catálogo diferia das pastas. Nenhum registo se perdeu (havia sempre uma cópia boa).
* *Com recuperação total* (versão do sprint): o `INVENTARIO?` revelou logo as três cópias apagadas em D (`INVENTARIO_FALTA`), e ao pedir os chunks o líder detetou por **hash** as cópias de B e de C (`INTEGRIDADE`, a +20,8 s e +21,0 s), passando à réplica seguinte; `RECUPERADO 1;300`; 6 `REPARACAO` na primeira ronda seguinte (+26,1 s). Fim: 0 registos perdidos, todos os chunks com 3 cópias, 0 cópias adulteradas.
* *Observação:* numa primeira execução, as alterações calharam nas três cópias do **mesmo** chunk (o de B, um dos de C e um dos de D); esse chunk ficou sem nenhuma cópia válida e os seus 32 registos duráveis perderam-se (`ArquivoCheck`: "registos duráveis perdidos: 32 [1-32]"). R = 3 tolera duas cópias más de um chunk, não três.

## Tabelas da secção 13

| Métrica | Valor |
| --- | --- |
| Tempo de um registo até `DURAVEL` (médio / máximo, s) | 1,2 / 5,1 (3148 registos de 11(a)–11(d)) |
| Volume guardado até ao primeiro `SUBREPLICADO`: α = 0 / 1 / 2 (MB) | 4,95 / 5,57 / 5,85 |
| Desvio-padrão da ocupação relativa no fim de 11(b): α = 0 / 1 / 2 (pp) | 13,7 / 8,0 / 8,9 (no instante do 1.º `SUBREPLICADO`: 18,3 / 13,8 / 11,0) |
| Início da reparação após a falha de uma réplica (mínimo / médio / máximo, s) | 30,9 / 32,2 / 33,9 |
| Duração da reparação, de `MORTA` ao último `ACK` (s) | 1,3 / 2,9 / 4,2 (mín. / méd. / máx.) |
| Convergência após `/config r` (2 / 4 / 3, s) | 4,8 / 3,9 / 2,9 |
| Parte dos chunks novos recebida pela réplica E em 11(d) (%) | 100 (7 de 7) |
| Chunks com número de cópias diferente de R no fim de cada ensaio | 0 em 11(a)–(e) e na 11(f) com recuperação total; 4 na 11(f) só com desafios de posse (3 min) |
| Ocorrências de texto em claro nas pastas das réplicas | 0 em todos os ensaios |

| Cenário (ensaio) | Escritas aceites durante a falha? | Menor número de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição sem intervenção? |
| --- | --- | --- | --- | --- | --- |
| Falha de uma réplica (c) | Sim (as rajadas continuaram; novos chunks nas três réplicas vivas) | 2 (durante ~30 s) | 0 | Heartbeat: `SUSPEITA` a +5 s, `MORTA` a +29 s; reconciliador repara na ronda seguinte | Sim |
| Perda do disco do líder (e) | Não (sem líder não há escritas) | 3 (as réplicas não foram afetadas) | 23 (LSN 261–283, chunk aberto) | O novo líder no arranque (sem `catalogo.txt`): `RECUPERADO` ~21 s depois | Sim (arranque com `master.key` e `replicas.txt`) |
| Manifesto antigo numa réplica (e) | — | 3 | 0 | `recuperarTudo`: `MANIFESTO_IGNORADO B;v1`, escolhida a v4 | Sim |
| Byte alterado (f) | Sim | 2 | 0 | Recuperação total: `INTEGRIDADE` (hash) ao pedir o chunk, +20,9 s; desafio de posse só se o intervalo de 1 KB cobrir o byte | Sim (reparação na ronda seguinte) |
| Chunks trocados (f) | Sim | 2 | 0 | `POSSE_FALHOU` (+68,7 s, com o líder a funcionar) ou `INTEGRIDADE` (+20,8 s e +21,0 s, na recuperação total) | Sim |
| Chunks apagados sem falha do processo (f) | Sim | 2 | 0 | `INVENTARIO_FALTA` na recuperação total (+20,7 s); com o líder a funcionar, só um `POSSE?` a essa réplica e a esse chunk o deteta (não aconteceu em 3 min) | Sim, depois de detetado |

## Falhas introduzidas

| Falha introduzida | Lado onde surgiu | Detetada por `ArquivoCheck`? | O que permitiu concluir |
| --- | --- | --- | --- |
| 1. Reserva de espaço desativada (`/rajada 400 10`, registos de 12 KB, `ACK` com 1,5 s de atraso para haver chunks em voo) | Réplica B (a de 2 MB) | **Sim**: "recusas QUOTA: 3" em B e B a 98,5 % (no controlo, sem a falha: 0 recusas, B a 83 %) | Sem reserva, todos os chunks em voo entre dois HB contam com o mesmo espaço livre de B; B recusou 3 `STORE` e o líder teve de procurar outras réplicas em 3 rondas extra. Com a reserva, o líder sabe que B já não tem espaço e diz-o (`SUBREPLICADO` quando nenhuma réplica tem espaço), em vez de enviar para B e ser recusado. Com `ACK` instantâneo (localhost) a falha não se manifestou: a janela em que há chunks sem `ACK` é mínima |
| 2. `chunkId` sobre o texto em claro | Réplicas (todas) | **Sim**: o chunk ficou com 0 cópias ("menos de R: 1") | Cada réplica calcula o SHA-256 do que recebe e recusa (`SHA-256 invalido`) porque não coincide com o `chunkId`; nenhum `ACK`, `SUBREPLICADO` e nada fica durável. Além disso, o identificador passaria a revelar se dois chunks têm o mesmo conteúdo e permitiria confirmar palpites sobre o texto |
| 3. Réplica que publica `ACK` antes de gravar, terminada logo a seguir | Réplica C e líder | **Sim**, antes de C ser declarada `MORTA`: "catálogo difere das pastas: 1", chunk de facto em [A, D] e no catálogo em [A, C, D] | O líder contou a cópia de C e marcou o chunk `DURAVEL` 6 ms depois desse `ACK`, com uma cópia que nunca existiu. Só a `MORTA` de C (30 s) levou à reparação; no fim, o relatório já está correto |
| 4. Reconciliador que só conta cópias `VIVA` (B suspensa 10 s com `kill -STOP`/`-CONT`) | Líder | Não diretamente (no fim, todos os chunks têm 3 cópias); vê-se nos eventos | Com a falha: 3 `SUBREPLICADO`, 3 `REPARACAO` e, quando B voltou, 3 `EXCESSO`/`DELETE`. Sem a falha: 0 de cada. Uma pausa de 10 s gerou tráfego de reparação e de remoção inútil |
| 5. `recuperarTudo` aceita o primeiro manifesto | Líder | Não diretamente (0 registos perdidos) | Com uma réplica antiga, a falha **não se manifestou** (B, com v3, respondeu primeiro): depende da ordem de chegada. Com o manifesto antigo em três réplicas, aceitou a **v1**: 4 dos 5 chunks só foram recuperados pelos inventários (`CHUNK_POSTERIOR`); com a regra do enunciado (apagar chunks desconhecidos), esses 200 registos perder-se-iam. E a versão seguinte (v2) foi recusada pelas réplicas, que já tinham v3 |
| 6. Nonce fixo (12 bytes a zero) | Nenhum visível | **Não**: 0 texto em claro, `/recuperar` correto, nenhuma `INTEGRIDADE` | Todos os `.hdr` com o mesmo nonce. Como cada chunk tem uma DEK diferente (HKDF com salt aleatório de 32 bytes), o par (chave, nonce) continua a não se repetir e a cifra continua segura. Se todos os chunks fossem cifrados diretamente com a MK, dois chunks com o mesmo nonce revelariam o XOR dos textos em claro e permitiriam forjar a tag GCM |

---

## Questões de reflexão

**1. Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perderia se só existissem os chunks?**
Cada réplica guarda um subconjunto diferente de chunks, e cada chunk é um bloco opaco: sem a master key não se lê, e mesmo com ela não se sabe *quais* chunks deviam existir. O catálogo diz que chunks existem, que intervalo de LSN cobre cada um, o seu tamanho e onde estão as cópias. Só com os chunks, seria preciso pedir tudo a todas as réplicas e decifrar tudo para descobrir os LSN, e não haveria forma de distinguir "o chunk dos LSN 31–60 perdeu-se" de "nunca existiu", nem de detetar uma réplica que esconde chunks. Por isso o catálogo é replicado (manifesto) e é tão crítico como a master key. Os inventários servem para completar o manifesto com o que mudou depois dele (11(e): 50 registos de um chunk posterior), mas não dizem o que falta.

**2. Na Figura 4, o que acontece a c1 quando A regressa em t = 62 s com o manifesto v1? Porque é que v1 é ignorado, e o que garante que uma réplica não consegue fazer passar um manifesto falso?**
A cópia de c1 que A traz é aceite: o `chunkId` é o hash do conteúdo, por isso qualquer cópia com esse id é exatamente c1, e o líder confirma-o ao calcular o hash. c1 fica com 4 cópias e o excesso é removido da réplica com menos espaço (B). Em 11(a) aconteceu isto mesmo. O v1 é ignorado porque o líder pede o manifesto a **todas** as réplicas e escolhe a versão **mais alta** que autentica (v4): a A não pode forjar um manifesto (sem a master key não produz uma tag GCM válida; um byte alterado falha o hash e a tag), mas pode devolver um antigo, e é isso que a escolha do máximo neutraliza. Como a versão também está dentro do texto cifrado, a réplica não consegue sequer anunciar o v1 como se fosse v5.

**3. Que informação dá o manifesto v3 a uma réplica que o guarda?**
Praticamente nenhuma sobre os registos: são bytes cifrados com uma DEK derivada da master key. A réplica vê o número da versão (quantas vezes o catálogo mudou), o tamanho arredondado a `PAD_BYTES` (uma ideia grosseira do número de chunks) e quando o recebe (o ritmo de escrita). Não vê os LSN, os autores, os textos, nem que réplicas têm que chunks. É o modelo zero-knowledge: protege o conteúdo, não esconde o volume aproximado nem o ritmo.

**4. Porque é que o `chunkId` é calculado sobre o texto cifrado e não sobre o texto em claro? Relacionar com a Falha 2.**
Sobre o cifrado, qualquer réplica verifica, sem a chave, que guarda exatamente os bytes que recebeu (hash no `STORE`, `POSSE`) e duas cópias com o mesmo id são iguais. Sobre o claro, a réplica não consegue verificar nada (não tem o claro) e o id passa a revelar informação: dois chunks com o mesmo conteúdo teriam o mesmo id, e quem suspeitasse do conteúdo podia calcular o hash e confirmar o palpite. Na Falha 2, as réplicas recusaram todos os `STORE` (o hash do que receberam não coincidia com o id), nenhum chunk ficou durável e o `ArquivoCheck` mostrou o chunk com 0 cópias.

**5. Mostrar no código onde se constrói o `aad`, onde se verifica o hash antes de decifrar e como `recuperarTudo` escolhe a versão mais alta.**
* `aad`: `ChunkCrypto.buildAad(keyVersion, salt, nonce)` = `"tpf-v1"` ‖ versão (4 bytes) ‖ salt ‖ nonce, usado em `seal` e em `open` (`cipher.updateAAD`).
* Hash antes de decifrar: `ChunkCrypto.open` começa por `computeSha256Hex(ciphertext)` contra o id; `Recovery.pedirChunk` faz a mesma verificação antes de chamar `open` (comentário "hash antes de decifrar"), e o mesmo para os manifestos em `recuperarTudo`.
* Versão mais alta: `Recovery.recuperarTudo`, no ciclo sobre os manifestos recebidos: só entram os que passam o hash, o `open` e `lido.versao() == versaoAnunciada`; fica `escolhido` com `lido.versao() > escolhido.versao()` (com a Falha 5, o primeiro).

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um `ACK`? Como foi evitada?**
O reconciliador podia ver um chunk com 2 cópias quando o 3.º `ACK` estava a ser processado, escolher uma 4.ª réplica e enviar-lhe os bytes: tráfego e espaço gastos numa cópia que, na ronda seguinte, seria removida como excesso. Evita-se porque o `ACK` é tratado dentro de `replicacaoLock` e o chunk só sai de `emCurso` depois de o catálogo ter a cópia; o reconciliador ignora chunks em `emCurso` e lê as cópias numa única chamada sincronizada do catálogo (ver *Concorrência*).

**7. Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? Comparar com os resultados da Falha 4.**
Porque uma `SUSPEITA` é, muitas vezes, uma máquina que reiniciou, que perdeu a rede uns segundos ou que está sobrecarregada: os dados continuam lá. Reparar nesse momento gastaria tráfego e espaço e, quando a réplica voltasse, haveria excesso para apagar. Na Falha 4, uma pausa de 10 s em B provocou 3 `SUBREPLICADO`, 3 `REPARACAO` e depois 3 `EXCESSO`/`DELETE`; com o código correto, 0. Com réplicas que são portáteis de alunos, isto aconteceria a cada fecho de tampa. O custo de esperar é a janela de reparação: até ~35 s com uma cópia a menos.

**8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de `ACK`? Relacionar com a janela de durabilidade.**
Perderam-se **23** (LSN 261–283), todos classificados pelo `ArquivoCheck` como "nunca selados": estavam no chunk aberto (que, meio segundo antes da falha, já tinha os LSN 261–278). Nenhum estava selado à espera de `ACK`, e 0 registos duráveis se perderam. Com `/rajada 300 100` (10 registos/s), a janela de durabilidade (`SELAGEM_MS` + `ACK_TIMEOUT_MS` ≈ 9 s) corresponde a até ~90 registos em risco; aqui perderam-se os ~2,3 s de registos desde a última selagem.

**9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**
Para calcular a resposta esperada é preciso ter os bytes; o líder só os tem garantidamente no momento da selagem (depois, `selados/` pode ser limpo, ou o disco perder-se). Pré-calcular permite verificar uma réplica sem lhe pedir o chunk inteiro: uma pergunta de 1 KB e uma resposta de 32 bytes. Não se podem reutilizar porque uma réplica que guardasse as respostas que já deu (32 bytes cada) podia apagar o chunk e continuar a responder certo; com um nonce novo e um intervalo aleatório, tem de ter os bytes no momento. Consequência: os desafios esgotam-se (8 por chunk), e cada um só cobre 1 KB, por isso um único byte alterado pode passar (em 11(f), as cópias de B nunca foram desafiadas no intervalo certo; foi o hash na leitura que as apanhou). Uma réplica que guarde só o hash do chunk não passa: o desafio pede o hash de `nonce ‖ bytes`, que não se calcula a partir do hash do chunk.

**10. A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por um conjunto de candidatos que partilhem a master key?**
A eleição do épico 1 (termo, maioria, voto persistido) resolveria a escolha do líder, mas a master key passaria a existir em várias máquinas: a superfície de ataque multiplica-se, e quem comprometer qualquer candidato lê tudo. Além disso, o líder não é só a chave: o LSN, o catálogo e a versão do manifesto teriam de ser replicados entre candidatos com consenso (dois líderes em termos diferentes atribuiriam os mesmos LSN e publicariam manifestos com versões que colidem), e um líder antigo teria de ser impedido de escrever (o termo teria de ir nos `STORE` e nos manifestos). Partilhar a chave sem a dar inteira a ninguém exigiria esquemas de partilha de segredo, fora do âmbito deste trabalho.
