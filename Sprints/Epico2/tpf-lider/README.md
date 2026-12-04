# Sprint E2-03 — Comunicação líder–réplicas e escrita replicada

O líder do arquivo Discord sela os registos em chunks cifrados e distribui-os por réplicas voluntárias ligadas ao hub WebSocket. O [enunciado do sprint](https://github.com/cunhaestgv/SD-2026-2027/issues/22) define o protocolo e as experiências. Os comandos `/config` e `/recuperar` mantêm as respostas provisórias de E2-02.

## Arranque

É necessário Java 17+, Maven, um bot Discord com *Message Content Intent*, o canal `#arquivo` e o papel `admin-arquivo`. Define `DISCORD_TOKEN` no ambiente local. Na pasta `Sprints/Epico2/tpf-lider`, regista os comandos uma vez e depois inicia o líder.

```powershell
mvn compile exec:java "-Dexec.mainClass=tpf.CommandRegistrar"
mvn compile exec:java
```

O hub escuta em `ws://localhost:8765`. Na pasta `Sprints/Epico2/tpf-replica`, compila uma vez e abre um terminal por réplica. Pede um token distinto com `/replica-token` para cada nova réplica. O administrador recebe-o numa resposta efémera e entrega-o diretamente ao operador.

```powershell
mvn compile
java -cp target/classes tpf.ReplicaService a ws://localhost:8765 8000000 TOKEN_A
java -cp target/classes tpf.ReplicaService b ws://localhost:8765 2000000 TOKEN_B
java -cp target/classes tpf.ReplicaService c ws://localhost:8765 4000000 TOKEN_C
```

Para lançar mais réplicas, usa um novo ID, quota e token por processo. Remove o argumento do token nas religações e conserva as chaves de `dados-<id>/`. Os IDs aceitam de 1 a 100 letras ASCII, algarismos, hífens ou sublinhados. Para ligações através de redes partilhadas, termina TLS à frente do hub e usa um URL `wss://` nas réplicas.

`/estado` apresenta o estado e a ocupação de cada réplica, as respetivas cópias confirmadas e os totais do catálogo. Usa `/replica-remover <id>` com a função `admin-arquivo` para revogar a chave e desligar a réplica. As cópias já confirmadas continuam registadas para o sprint de manutenção. `/registar`, `/rajada` e as mensagens em `#arquivo` conservam a persistência local de E2-02.

## Configuração

| Propriedade JVM | Valor por omissão |
| --- | ---: |
| `tpf.porto` | 8765 |
| `tpf.periodo.hb.ms` | 2000 |
| `tpf.suspeita.ms` | 6000 |
| `tpf.morta.ms` | 10000 |
| `tpf.token.validade.ms` | 600000 |
| `tpf.r` | 3 |
| `tpf.w.min` | 2 |
| `tpf.ack.timeout.ms` | 4000 |
| `tpf.max.rondas` | 3 |
| `tpf.margem.bytes` | 65536 |
| `tpf.alfa` | 1.0 |
| `tpf.backoff.min.ms` | 1000 |
| `tpf.backoff.max.ms` | 30000 |

Configura heartbeat e backoff com `-D` na JVM da réplica. O tamanho máximo dos registos serializados por chunk, a unidade de padding e o prazo de selagem mantêm as propriedades de E2-02, `tpf.chunk.max.bytes`, `tpf.pad.bytes` e `tpf.selagem.ms`.

## Protocolo WebSocket

Cada mensagem de aplicação é uma mensagem de texto UTF-8. Os campos são separados por `;`. As chaves públicas, nonces, assinaturas, cabeçalhos e bytes cifrados usam Base64. O token aleatório usa Base64 URL-safe sem padding. O chunk ID e o hash são SHA-256 em hexadecimal minúsculo.

| Origem → destino | Formato |
| --- | --- |
| Réplica → hub, primeiro registo | `OLA;<id>;<chavePublicaB64>;<token>` |
| Réplica → hub, religação | `OLA;<id>` |
| Hub → réplica | `DESAFIO;<nonceB64>` |
| Réplica → hub | `PROVA;<id>;<assinaturaB64>` |
| Réplica → hub | `SUB;tpf-r-<id>` e `SUB;tpf-ctl` |
| Réplica → líder, via hub | `PUB;tpf-lider;HB;<id>;<usados>;<quota>` |
| Réplica → líder, após autenticar | `PUB;tpf-lider;INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` |
| Líder → réplica, via hub | `PUB;tpf-r-<id>;STORE;<chunkId>;<hdrB64>;<binB64>` |
| Réplica → líder, via hub | `PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>` |

O inventário vazio deixa o último campo em branco. O hub produz um nonce aleatório de 32 bytes por ligação e a réplica assina `tpf-registo|<id>|<nonceB64>` com Ed25519. O hub só aceita `SUB` e `PUB` após autenticação. O tópico dirigido é privado à réplica indicada. `tpf-ctl` é o tópico de difusão reservado para o sprint seguinte. Mensagens fora de ordem ou dirigidas a um tópico proibido geram `ERRO` e fecho WebSocket com código 1008. O token só é consumido depois da prova válida e da escrita atómica em `replicas.txt`.

Depois de enviar `PROVA`, o cliente espera pelo `Pong` de um `Ping` enviado na mesma ligação WebSocket. A resposta é um frame de controlo do WebSocket. A réplica segue então com `SUB`, `INVENTARIO` e `HB`.

## Escrita e sincronização

O líder persiste `registos.log` com LSN crescente e `FileChannel.force(true)`. Cada linha segue `lsn;instante;autor;canal;textoBase64`. O selador serializa as linhas UTF-8, acrescenta o comprimento em quatro bytes e padding aleatório. Usa HKDF-SHA256 com salt de 32 bytes e `info="tpf-chunk-v1"` para derivar uma chave por chunk e cifra com AES-256-GCM. O nonce tem 12 bytes e o AAD liga o prefixo do formato, a versão da chave, o salt e o nonce. O `.bin` contém a cifra e a tag. O `.hdr` guarda `keyVersion`, `salt`, `nonce`, `lsnDe`, `lsnAte` e `tamanhoPlaintext`. A réplica recebe só o par de ficheiros selados. Mantém `master.key`, logs, chaves das réplicas e dados reais fora do Git.

O distribuidor deteta o `.hdr` publicado pelo selador após o `.bin`. Regista o chunk como `SELADO` e escolhe até R réplicas com espaço livre efetivo suficiente para o `.bin` mais a margem. As réplicas escolhidas no mesmo envio ficam excluídas nas rondas seguintes. Antes de publicar os `STORE`, o líder grava atomicamente o número da ronda e as réplicas escolhidas em `selados/<chunkId>.rondas`. Após o prazo de ACK, liberta as reservas pendentes e tenta preencher as cópias ainda em falta. As rondas continuam após a durabilidade até R cópias ou até `MAX_RONDAS`.

No reinício, o líder mantém as confirmações do catálogo e retoma apenas as rondas ainda disponíveis. Uma ronda já gravada conta para o limite mesmo que o líder tenha parado antes de enviar todos os `STORE`. Para chunks de versões anteriores, o líder importa as rondas e os envios de `eventos-lider.txt`. Sem esse ficheiro, um chunk que já estava no catálogo fica com as rondas esgotadas.

O catálogo usa o formato `chunkId;lsnDe;lsnAte;tamanho;replicas;estado`. O tamanho representa os bytes do `.bin` contabilizados para a quota e as réplicas ficam separadas por vírgula. A entrada é `DURAVEL` quando tem pelo menos `max(W_MIN, floor(R/2)+1)` cópias confirmadas. É subreplicada quando tem menos de R cópias, inclusive quando já é durável. O catálogo e as chaves das réplicas são gravados num temporário do mesmo diretório, sincronizado e movido com `ATOMIC_MOVE`.

As callbacks JDA e os temporizadores de selagem partilham `RegistoLocal` e `SeladorChunks`, cujas operações são sincronizadas. O `PubSubHub` protege com um monitor as sessões, chaves, tokens e subscrições. Encaminha mensagens autorizadas com o ID autenticado para a fila de replicação sem esperar pela escrita em disco. A fila única trata heartbeats, prazos, rondas, ACK e revogações. O `ReplicaRegistry` protege transições e reservas com o seu monitor. O `Catalog` persiste alterações e devolve cópias imutáveis sob o seu próprio monitor, incluindo as leituras de `/estado`. Os escritores de `eventos-lider.txt` usam um bloqueio comum.

Na réplica, a callback WebSocket e o temporizador de heartbeat partilham a ligação sob o mesmo monitor, e os `sendText` são encadeados. Assim, um ACK é enfileirado antes de um HB que já inclua os bytes do mesmo STORE. A réplica atualiza `usados` ao gravar o `.bin` e envia o ACK só após mover também o `.hdr`. Se parar entre os dois movimentos, o mesmo STORE pode concluir a gravação no arranque seguinte. Um STORE repetido de um par completo confirma-o sem reescrever.

## Ensaios

Executa estes comandos em PowerShell a partir de `Sprints/Epico2`.

```powershell
mvn -f tpf-lider/pom.xml verify dependency:build-classpath "-Dmdep.outputFile=target/dependencies.txt"
mvn -f tpf-replica/pom.xml verify
$cp = "tpf-lider/target/classes;tpf-replica/target/classes;" + (Get-Content -Raw tpf-lider/target/dependencies.txt).Trim()
javac -encoding UTF-8 --release 17 -cp $cp -d tpf-lider/target/classes (Get-ChildItem tpf-lider/src/test/manual/tpf/*.java).FullName
java -cp $cp tpf.CryptoCheck
java -cp $cp tpf.SeladorCheck
java -cp $cp tpf.E202Check
java -cp $cp tpf.E203Check
0,1,2 | ForEach-Object { java "-Dtpf.alfa=$_" -cp $cp tpf.E203Check placement }
java "-Dtpf.r=5" -cp $cp tpf.E203Check quorum
```

O ensaio local usa o hub e réplicas WebSocket reais com dados temporários. Verifica registo, expiração e reutilização do token, rejeição de provas e tópicos inválidos, estados, backoff, reservas concorrentes, quotas, integridade, rondas, revogação e catálogo. Com o bot ligado ao Discord, usa `/replica-token`, `/rajada 50 0` e `/estado` para demonstrar o fluxo a partir do canal. Consulta `eventos-lider.txt` e `eventos-<id>.txt` para confirmar a ordem do STORE e dos ACK.

Medição local sobre 10 000 chunks. Cada valor indica a percentagem de primeiras escolhas.

| α | 8 MB | 2 MB | 4 MB | 6 MB |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 25,34% | 24,62% | 24,54% | 25,50% |
| 1 | 40,21% | 9,96% | 19,41% | 30,42% |
| 2 | 53,12% | 3,28% | 12,86% | 30,74% |

## Questões de reflexão

1. **Token e Ed25519.** A prova Ed25519 demonstra posse da chave. O token autoriza o primeiro registo dessa chave. Se alguém intercetar o token ainda válido, pode usar o seu próprio par de chaves para o consumir primeiro. A entrega privada e o TLS protegem essa etapa.
2. **Identidade no desafio.** Ligar a assinatura ao ID, ao prefixo do protocolo e ao nonce vincula a prova à identidade, à finalidade e à ligação. Uma assinatura de outro ID ou sessão falha a verificação.
3. **Escolha e reserva.** Se uma réplica permitir mais 90 bytes além da margem, dois chunks de 80 bytes poderiam ler os mesmos 90 bytes livres e escolhê-la antes de qualquer reserva. Reservar na mesma secção faz o segundo chunk ver só 10 bytes disponíveis.
4. **Limiar de durabilidade.** `W_MIN` garante um mínimo absoluto e a maioria cresce com R. Com R=5 e W_MIN=2 são precisos 3 ACK. W=1 deixa a durabilidade dependente de uma única réplica. Exigir R confirmações aumenta a espera e pode bloquear a declaração perante uma réplica lenta ou indisponível.
5. **Escritor único.** Os chunks são imutáveis, têm ID derivado da cifra e partem de um único líder. Os ACK contam cópias da mesma versão. O quórum aqui expressa durabilidade, sem arbitragem entre versões concorrentes.
6. **Peso.** Com α=1 a probabilidade da primeira escolha é proporcional ao espaço livre. α=2 privilegia mais as quotas grandes. Com α=0 todos os candidatos elegíveis têm o mesmo peso e o espaço livre continua a determinar quem passa o filtro de margem.
7. **ACK após persistência.** Se fosse enviado antes da gravação, uma paragem podia deixar o líder a contar uma cópia incompleta. Sincronizar e mover atomicamente cada ficheiro, com o cabeçalho por último, preserva a correspondência entre o ACK e um par completo.
8. **Identidade do ACK.** Qualquer cliente pode escolher o texto que coloca no campo ID. O líder associa o ACK à ligação que demonstrou posse da chave e verifica que essa réplica tinha um STORE pendente para o chunk.
