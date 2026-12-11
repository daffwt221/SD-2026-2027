# Arquivo replicado do Discord — E2-03 e E2-04

O líder do arquivo Discord sela os registos em chunks cifrados e distribui-os por réplicas voluntárias ligadas ao hub WebSocket. O [enunciado do sprint](https://github.com/cunhaestgv/SD-2026-2027/issues/22) define o protocolo e as experiências. O E2-04 acrescenta manutenção da replicação e recuperação.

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

## E2-04 — Manutenção e recuperação

O líder usa uma tarefa periódica para repor as cópias em falta e remover excedentes. Uma réplica suspeita continua a contar para R. Uma réplica morta deixa de contar até voltar a ligar-se. Uma reparação usa o par em `selados/` ou pede-o a uma réplica com `FETCH`. O `ACK` da reparação entra pelo mesmo caminho de validação da escrita inicial. O líder pode pedir inventários, testar a posse de intervalos de bytes e descartar cópias ausentes ou inválidas.

O manifesto viaja cifrado, com uma versão crescente. O conteúdo cifrado inclui a versão e o catálogo em UTF-8 no mesmo formato de `catalogo.txt`. O texto do catálogo é antecedido pelo marcador ASCII `TPF-MANIFESTO-1` e pela versão em oito bytes big-endian. A versão interna autenticada tem de coincidir com a versão anunciada. O líder publica quando o catálogo muda e volta a publicar ao fim de 30 segundos, por omissão. O intervalo reenvia o catálogo mesmo sem novas escritas, com um custo limitado quando o sistema está parado. Uma réplica guarda a mensagem inteira em `manifesto.bin` e só aceita uma versão superior à que já tem.

Na recuperação parcial, `/recuperar de:<LSN> ate:<LSN>` lê das réplicas e verifica o hash antes da autenticação AES-GCM. Se uma cópia falhar, tenta outra e indica as lacunas. As respostas Discord são efémeras e podem incluir um anexo. Na recuperação total, o líder arranca com `master.key` e `replicas.txt`, recolhe manifestos e usa o de versão mais alta que autentica. Cruza inventários, descarrega as cópias verificadas e reconstrói o log e o catálogo. A versão seguinte excede a versão recuperada. Para chunks posteriores ao manifesto, a recuperação total normal verifica as cópias devolvidas por `FETCH` de pelo menos W réplicas distintas antes de os integrar. Isto pode preservar um chunk cujo último ACK se perdeu. Um inventário por si só é insuficiente.

### Mensagens e parâmetros

As réplicas anunciam a versão do manifesto num quinto campo de `HB`. Um `INVENTARIO` espontâneo tem pedido `0`; as respostas a pedidos repetem o identificador gerado pelo líder. Em `DATA`, o último campo opcional transporta o cabeçalho original em Base64. Assim, o líder pode preservar os metadados ao reparar o chunk. Uma resposta a `MANIFESTO?` pode incluir o pedido como campo final; a versão autenticada fica dentro da cifra. O restante formato segue o [enunciado E2-04](https://github.com/cunhaestgv/SD-2026-2027/issues/23).

| Propriedade JVM | Valor por omissão |
| --- | ---: |
| `tpf.reconciliacao` | 5 000 ms |
| `tpf.manifesto` | 30 000 ms |
| `tpf.esperaManifesto` | 10 000 ms |
| `tpf.reparacoes` | 20 chunks por ronda |
| `tpf.desafios` | 8 desafios por chunk |
| `tpf.desafioBytes` | Até 1 024 bytes por desafio |

Em execução, `/config r n:<n>` altera R. `/estado` mostra os chunks abaixo de R, iguais a R e acima de R, o número de reparações em curso e as versões do manifesto.

### Concorrência

A fila do `ChunkDispatcher` ordena os ACKs, os heartbeats, as alterações por inventário, as reservas e os prazos. O reconciliador usa um executor próprio para poder ler ficheiros ou aguardar `FETCH`; delega o início de uma reparação e a eliminação do excesso à fila, onde se valida de novo o estado. As leituras do catálogo recebem snapshots imutáveis e cada alteração persiste sob o monitor do catálogo, pelo que uma confirmação parcial nunca aparece num snapshot. O `ReplicaRegistry` também usa um monitor para atualizar estados e escolher e reservar destinos. O RTT usado na recuperação vem de Ping/Pong WebSocket enviados após os heartbeats. Os desafios persistem os nonces usados antes de publicar o pedido. A recuperação total precede o arranque da selagem e dos comandos Discord.

### Questões de reflexão E2-04

1. **Porque é o catálogo essencial para recuperar os dados?** Os chunks cifrados isolados não indicam quais os intervalos de LSN que representam, a ordem lógica nem quais as cópias confirmadas. O catálogo associa cada chunk ao intervalo de registos, às réplicas e ao estado de durabilidade. O manifesto permite reconstruir esse catálogo após a perda do disco do líder.

2. **O que acontece quando A regressa com um manifesto antigo?** O líder não deve substituir o estado recuperado por uma versão anterior. Escolhe o manifesto autenticado de versão mais alta; depois usa os inventários para reconciliar as cópias e remover excedentes. A autenticação AES-GCM impede que uma réplica sem a master key fabrique um manifesto válido.

3. **O que sabe uma réplica sobre o manifesto que armazena?** Conhece a mensagem cifrada, a versão anunciada e os bytes necessários para a devolver. Não consegue ler os intervalos LSN, as relações entre chunks e réplicas ou os registos, porque não possui a master key. É o princípio zero-knowledge aplicado ao armazenamento.

4. **Porque calcular chunkId sobre o texto cifrado?** O identificador permite verificar diretamente a integridade dos bytes armazenados sem expor informação sobre o conteúdo original. Com a Falha 2, o ID é calculado sobre o texto em claro, deixando de corresponder ao SHA-256 da cifra e causando a rejeição do chunk.

5. **Onde se constrói o AAD e como se verifica a recuperação?** O método ChunkCrypto.aad() constrói os dados autenticados da cifra, incluindo o prefixo do protocolo, a versão, o salt e o nonce. ChunkCrypto.open() verifica primeiro o hash do conteúdo cifrado e depois a autenticação AES-GCM. Recovery escolhe o manifesto de maior versão que consiga autenticar.

6. **Como evitar inconsistências entre o reconciliador e os ACK?** Uma leitura durante uma atualização não deve observar um catálogo parcialmente alterado. O Catalog sincroniza as suas operações e devolve entradas imutáveis. O ChunkDispatcher processa ACK e decisões de envio numa fila própria; o reconciliador delega operações de reparação nessa fila, voltando a verificar as condições antes de agir.

7. **Porque continuam a contar as réplicas SUSPEITA?** Uma réplica SUSPEITA pode estar apenas temporariamente sem comunicar. Contá-la evita reparações prematuras e tráfego adicional. Com a Falha 4, apenas as réplicas VIVA contam, podendo surgir uma sub-replicação aparente antes de a réplica estar MORTA.

8. **Que registos se perderam quando o líder falhou?** No ensaio principal 11(e), o líder terminou no LSN 135 e foram recuperados 94 registos duráveis. Os restantes 41 não tinham sido selados e confirmados como duráveis. Na variante com manifesto antigo, recuperaram-se 96 registos duráveis e perderam-se 39 não selados. Não se observaram perdas de registos classificados como duráveis nesses ensaios.

9. **Porque pré-calcular desafios de posse e não os reutilizar?** O líder prepara previamente o resultado esperado para intervalos específicos dos bytes cifrados, sem precisar de confiar na réplica durante a verificação. Cada desafio usa um nonce próprio. Reutilizá-lo permitiria que uma réplica guardasse uma resposta antiga e a repetisse sem demonstrar que ainda possui os bytes.

10. **Que problema surge com vários candidatos a líder?** Passa a existir o risco de dois líderes aceitarem escritas concorrentes, publicarem catálogos divergentes ou atribuírem os mesmos LSN a registos diferentes. A master key partilhada não resolve a eleição nem a consistência. Seriam necessários mecanismos adicionais de liderança, coordenação e consenso, fora do âmbito deste projeto.
### Teste numa call, sem VPN ou portas no router

Corram o líder e quatro processos de réplica no mesmo PC, com a call em partilha de ecrã. Usem os comandos de arranque acima, o endereço `ws://localhost:8765` e IDs `a`, `b`, `c` e `d`. Executem `/estado`, depois `/rajada n:50 intervaloms:0`. Quando um chunk tiver três confirmações, parem uma réplica que o recebeu. Sigam `ESTADO`, `SUBREPLICADO`, `REPARACAO` e `ACK` em `eventos-lider.txt`. Ao voltar a arrancar essa réplica com o mesmo ID e pasta, sigam `INVENTARIO` e, se existir excesso, `REMOVIDO`. A simulação usa falhas de processo, com armazenamento físico no mesmo computador.

A partir de `Sprints/Epico2`, depois de preparar o classpath como na secção **Ensaios**:

```powershell
java -cp $cp tpf.RecoveryCheck
'atraso','lacuna','posterior','falha5' | ForEach-Object { java -cp $cp tpf.RecoveryCheck $_ }
java -cp $cp tpf.E204Check
java -cp $cp tpf.ArquivoCheckTest
java -cp $cp tpf.ArquivoCheck "ensaio/lider" "ensaio/a/dados-a" "ensaio/b/dados-b" "ensaio/c/dados-c" --referencia "ensaio/referencia"
```

O `ArquivoCheck` lê as pastas existentes. Pode receber um `falhas.txt` posicional com linhas `id;instante-ISO`, `--quotas <ficheiro>` com linhas `id;bytes` e `--r <n>` para o objetivo de replicação. Para avaliar perdas, guardem uma pasta de referência com o `registos.log`, `eventos-lider.txt` e, se disponível, `catalogo.txt` anteriores à perda do líder. Sem referência, o relatório indica quando o cálculo carece de dados.

No ensaio local E204Check com quatro processos WebSocket, o novo líder recuperou os cinco LSN duráveis e retomou a escrita no LSN 6. O ArquivoCheck mediu um chunk com as três cópias esperadas, zero LSN duráveis perdidos e zero ficheiros com texto em claro. Esta execução foi em localhost e sem um bot ligado ao Discord.

### Experiências e falhas injetadas

Usem exclusivamente pastas de ensaio. As propriedades são lidas na JVM do líder, exceto a falha 3, que se liga na réplica escolhida. É preciso repetir os ensaios do enunciado para produzir as medições nas vossas condições.

| Falha | Propriedade | O que muda no ensaio |
| --- | --- | --- |
| 1 | `-Dtpf.falha1=true` | O líder deixa de reservar espaço na seleção. |
| 2 | `-Dtpf.falha2=true` | O ID passa a ser o hash do texto em claro, pelo que a verificação normal da cifra falha. |
| 3 | `-Dtpf.falha.ackAntesDeGravar=true` | A réplica emite ACK e pausa antes da escrita. Podem pará-la ao observar `ACK_ANTES_DE_GRAVAR`. |
| 4 | `-Dtpf.falha4=true` | O reconciliador passa a contar só as réplicas vivas. |
| 5 | `-Dtpf.falha5=true` | A recuperação usa o primeiro manifesto que autentica. |
| 6 | `-Dtpf.falha6=true` | A selagem usa um nonce de zeros. O salt continua a derivar uma chave por chunk. |

O valor de referência para a janela de escrita antes de confirmação é cerca de 9 s, pela soma dos 5 s de selagem e dos primeiros 4 s à espera de ACK. Rondas adicionais ou falta de destinos podem alargá-la. Usem os eventos `REGISTO`, `SELADO` e `DURAVEL` para medir a janela real.

#### Resultados medidos em localhost (sem Discord)

Os ensaios abaixo foram executados com o hub WebSocket e processos de réplica reais na mesma máquina, usando pastas temporárias independentes. Não representam medições através dos comandos Discord.

| Ensaio | Resultado observado em localhost | Limitações |
| --- | --- | --- |
| 11(a) | Recuperados 90 LSN duráveis; 5 LSN nunca selados não recuperados; manifesto antigo v3 ignorado perante v12; excesso de réplicas removido; zero perdas duráveis. | Recuperação ensaiada localmente, sem Discord. |
| 11(b) | Rajadas de 400 registos a 50 ms, com α=0, 1 e 2; 5 chunks duráveis por execução. Desvio-padrão de ocupação: 1,58 pp; 0,47 pp; 1,44 pp, respetivamente. | α=1 foi o mais equilibrado nesta amostra, não sendo uma conclusão universal. |
| 11(c) | Rajada de 300 registos a 100 ms; falhas sucessivas de A, B e C durante a escrita. Deteção e reparação totais: 1,750 s; 1,955 s; 2,186 s. Sete chunks duráveis, com R=3 no final e sem perdas duráveis. | Tempos obtidos pela condição de convergência do ensaio; não equivalem necessariamente ao instante do último ACK. |
| 11(d) | Transições R=3→2→3→4→3 num cenário de um chunk: 0,409 s, 0,447 s, 0,442 s e 0,369 s. Noutro cenário, E recebeu 6 de 10 chunks (60%). | Transições de R e entrada de E foram verificadas em cenários separados. |
| 11(e) | Processo do líder terminado abruptamente no LSN 135. Cenário principal: 94 LSN duráveis recuperados, 41 nunca selados. Variante: manifesto antigo v7 em A, escolhida versão v23; 96 LSN duráveis recuperados, 39 nunca selados. Zero perdas duráveis. | Recuperação a partir de master.key e replicas.txt com réplicas em execução; sem Discord. |
| 11(f) | 200/200 registos recuperados e log idêntico por SHA-256. Corrupção em B e troca em C rejeitadas com eventos INTEGRIDADE. Três cópias eliminadas em D repostas. Auditoria final: 40/40 cópias válidas, 10 chunks duráveis e R=4. | O controlador inicial de reparação falhou por um critério de contagem demasiado restritivo; o critério foi corrigido e compilado, e a auditoria independente passou. A nova versão do controlador ainda não foi executada de ponta a ponta. |
| Falhas 1–6 | Seis mecanismos validados: reservas, hash da cifra, ACK prematuro, contagem de réplicas suspeitas, seleção de manifesto e nonce fixo. | Testes de comportamento específicos; não constituem seis ensaios distribuídos completos de perdas e reparações. |

#### Validação das seis falhas

- **Falha 1:** reserva normal impede uma segunda escolha de 80 bytes; com a flag, a segunda escolha é aceite sem reserva.
- **Falha 2:** o ID calculado sobre o texto em claro é rejeitado na leitura por hash inválido.
- **Falha 3:** a réplica envia ACK antes da escrita; foi interrompida durante a pausa, deixando a cópia física ausente.
- **Falha 4:** uma réplica SUSPEITA é contada normalmente, mas excluída com a flag (3 para 2 cópias).
- **Falha 5:** o teste normal recuperou o manifesto mais recente; com a flag, foi aceite o primeiro manifesto autenticado e perdeu-se um registo recuperável no cenário simulado.
- **Falha 6:** o nonce passou a 12 bytes a zero; salts distintos e leitura autenticada confirmados.

Os testes 1, 2, 4 e 6 foram verificações isoladas de componentes. A falha 3 utilizou processos WebSocket reais. A falha 5 foi verificada com o simulador de respostas RecoveryCheck. Não foram efetuadas medições completas de perda e reposição para cada flag.

As medições com os comandos `/rajada`, `/estado` e `/recuperar` através do bot Discord permanecem por realizar. Os resultados acima não devem ser apresentados como obtidos no Discord.

Os ficheiros de ensaio `E204Ensaio11a`, `E204Ensaio11b`, `E204Ensaio11cCompleto`, `E204Ensaio11d`, `E204Ensaio11e`, `E204Ensaio11eManifesto` e `E204Ensaio11f*` permitem consultar e repetir os cenários correspondentes, respeitando as limitações indicadas.
