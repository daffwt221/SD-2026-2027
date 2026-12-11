package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Liga os chunks selados à replicação do líder, numa única fila de trabalho. */
public final class ChunkDispatcher implements AutoCloseable {
    private static final class Envio {
        final String id;
        final long tamanho;
        final String mensagem;
        final Set<String> tentadas = new HashSet<>();
        final Set<String> pendentes = new HashSet<>();
        int ronda;
        long prazo;
        boolean reparacao;

        Envio(String id, byte[] header, byte[] cifra) {
            this.id = id;
            tamanho = cifra.length;
            Base64.Encoder b64 = Base64.getEncoder();
            mensagem = "STORE;" + id + ";" + b64.encodeToString(header) + ";" + b64.encodeToString(cifra);
        }
    }

    private final Path pasta;
    private final Path selados;
    private volatile Recovery recovery;
    private volatile Reconciler reconciler;
    private volatile Manifesto manifesto;
    private DesafiosPosse desafios;
    private volatile boolean manutencaoAtiva;
    private volatile int reparacoesEmCurso;
    private final Catalog catalogo;
    private final ProgressoEnvios progresso;
    private final ReplicaRegistry registry;
    private final EventosLider eventos;
    private final PubSubHub hub;
    private final ScheduledExecutorService fila = Executors.newSingleThreadScheduledExecutor(tarefa -> {
        Thread thread = new Thread(tarefa, "replicacao-lider");
        thread.setDaemon(true);
        return thread;
    });
    private final AtomicBoolean encerrado = new AtomicBoolean();
    private final Map<String, Envio> envios = new HashMap<>();
    private final Set<String> processados = new HashSet<>();

    public ChunkDispatcher(Path pasta, int porto) throws IOException {
        this.pasta = pasta;
        selados = pasta.resolve("selados");
        catalogo = new Catalog(pasta.resolve("catalogo.txt"));
        Path ficheiroEventos = pasta.resolve("eventos-lider.txt");
        progresso = new ProgressoEnvios(selados);
        progresso.importarHistorico(ficheiroEventos, catalogo.snapshot());
        eventos = new EventosLider(ficheiroEventos);
        registry = new ReplicaRegistry(eventos);
        hub = new PubSubHub(porto, pasta.resolve("replicas.txt"), registry, eventos,
                (id, mensagem) -> {
                    long recebidoMs = System.currentTimeMillis();
                    long recebidoNanos = System.nanoTime();
                    Recovery atual = recovery;
                    if (atual != null && atual.onMessage(id, mensagem)) return;
                    if (!encerrado.get()) fila.execute(() -> {
                        try {
                            receber(id, mensagem, recebidoMs, recebidoNanos);
                        } catch (IOException | RuntimeException e) {
                            eventos.registar("ERRO", "Mensagem de " + id + ": " + e);
                        }
                    });
                });
    }

    public void iniciar() throws Exception {
        iniciarHub();
        iniciarDistribuicao();
    }

    void iniciarHub() throws Exception {
        hub.start();
        hub.esperarArranque();
    }

    void iniciarDistribuicao() {
        long periodo = Math.max(1, Math.min(250, Math.min(Wire.SUSPEITA_MS, Wire.ACK_TIMEOUT_MS) / 4));
        fila.scheduleWithFixedDelay(this::atualizar, Math.min(Wire.PERIODO_HB_MS, Wire.ACK_TIMEOUT_MS),
                periodo, TimeUnit.MILLISECONDS);
    }

    void prepararManutencao() throws IOException {
        manifesto = new Manifesto(pasta);
        recovery = new Recovery(pasta, catalogo, registry, hub::publish, eventos, manifesto);
        desafios = new DesafiosPosse(pasta);
        reconciler = new Reconciler(selados, catalogo, registry, eventos, hub, this, manifesto, recovery, desafios);
    }

    void configurarSelador(SeladorChunks selador) {
        selador.usarDesafios(desafios);
    }

    void iniciarManutencao() {
        manutencaoAtiva = true;
        reconciler.iniciar();
    }

    long recuperarTudo() throws IOException, InterruptedException {
        return recovery.recuperarTudo();
    }

    Recovery.Resultado recuperar(long de, long ate) throws IOException, InterruptedException {
        return recovery.recuperarComDiagnostico(de, ate);
    }

    void configurarR(int r) {
        Wire.definirFatorReplicacao(r);
        eventos.registar("CONFIG_R", Integer.toString(r));
    }

    CompletableFuture<Boolean> temEnvio(String chunk) {
        return naFila(() -> envios.containsKey(chunk));
    }

    CompletableFuture<Void> reparar(String chunk, byte[] hdr, byte[] bin, String origem) {
        return naFila(() -> {
            var entrada = catalogo.obter(chunk);
            if (entrada == null || envios.containsKey(chunk)) return null;
            int faltam = Wire.fatorReplicacao() - copiasAtivas(entrada);
            if (faltam <= 0) return null;
            var envio = new Envio(chunk, hdr, bin);
            envio.reparacao = true;
            envio.prazo = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Wire.ACK_TIMEOUT_MS);
            var destinos = registry.reserveAndChoose(chunk, envio.tamanho, faltam, entrada.replicas());
            for (String id : destinos) {
                eventos.registar("REPARACAO", chunk + ";" + origem + ";" + id);
                if (hub.publish(Wire.topicoReplica(id), envio.mensagem)) {
                    envio.pendentes.add(id);
                    eventos.registar("STORE", chunk + " -> " + id);
                } else {
                    registry.libertar(id, envio.tamanho);
                }
            }
            if (!envio.pendentes.isEmpty()) {
                envios.put(chunk, envio);
                reparacoesEmCurso++;
            }
            return null;
        });
    }

    CompletableFuture<Void> removerExcesso(String chunk) {
        return naFila(() -> {
            var entrada = catalogo.obter(chunk);
            if (entrada == null || envios.containsKey(chunk)) return null;
            var atuais = registry.snapshot().stream()
                    .filter(r -> r.estado() != ReplicaRegistry.Estado.MORTA && entrada.replicas().contains(r.id()))
                    .sorted(java.util.Comparator.comparingLong(r -> r.quota() - r.usados() - r.reservados()))
                    .toList();
            int excesso = atuais.size() - Wire.fatorReplicacao();
            if (excesso > 0) eventos.registar("EXCESSO", chunk + ";" + atuais.size());
            for (var replica : atuais) {
                if (excesso <= 0) break;
                if (replica.estado() != ReplicaRegistry.Estado.VIVA) continue;
                if (reconciler.apagar(chunk, replica.id())) excesso--;
            }
            return null;
        });
    }

    private int copiasAtivas(Catalog.EntradaCatalogo entrada) {
        return (int) registry.snapshot().stream()
                .filter(r -> entrada.replicas().contains(r.id()))
                .filter(r -> Boolean.getBoolean("tpf.falha4")
                        ? r.estado() == ReplicaRegistry.Estado.VIVA : r.estado() != ReplicaRegistry.Estado.MORTA)
                .count();
    }

    private <T> CompletableFuture<T> naFila(java.util.concurrent.Callable<T> tarefa) {
        var resultado = new CompletableFuture<T>();
        fila.execute(() -> {
            try {
                resultado.complete(tarefa.call());
            } catch (Exception e) {
                resultado.completeExceptionally(e);
            }
        });
        return resultado;
    }

    int porto() { return hub.getPort(); }

    public String gerarToken() { return hub.gerarToken(); }

    public CompletableFuture<Boolean> removerReplica(String id) {
        CompletableFuture<Boolean> resultado = new CompletableFuture<>();
        fila.execute(() -> {
            try {
                boolean removida = hub.removerReplica(id);
                if (removida) envios.values().forEach(envio -> envio.pendentes.remove(id));
                resultado.complete(removida);
            } catch (IOException e) {
                resultado.completeExceptionally(e);
            }
        });
        return resultado;
    }

    private void atualizar() {
        registry.atualizarEstados(System.currentTimeMillis());
        if (manutencaoAtiva) {
            try {
                reconciler.expirarPosses(System.nanoTime());
            } catch (IOException e) {
                eventos.registar("ERRO", "Prazo do desafio de posse: " + e);
            }
        }
        for (Envio envio : new ArrayList<>(envios.values())) {
            if (System.nanoTime() - envio.prazo < 0) continue;
            for (String id : envio.pendentes) registry.libertar(id, envio.tamanho);
            envio.pendentes.clear();
            if (!envio.reparacao && envio.ronda < Wire.MAX_RONDAS) enviarRonda(envio);
            else terminar(envio);
        }
        try (var headers = Files.newDirectoryStream(selados, "*.hdr")) {
            for (Path header : headers) {
                String nome = header.getFileName().toString();
                String id = nome.substring(0, nome.length() - 4);
                if (!Wire.idChunkValido(id) || processados.contains(id) || envios.containsKey(id)) continue;
                try {
                    carregarChunk(id, header);
                } catch (IOException | RuntimeException e) {
                    eventos.registar("ERRO", "Chunk " + id + ": " + e.getMessage());
                }
            }
        } catch (java.nio.file.NoSuchFileException e) {
            // O selador pode ainda não ter criado a pasta.
        } catch (IOException e) {
            eventos.registar("ERRO", "Leitura de selados: " + e.getMessage());
        }
    }

    private void carregarChunk(String id, Path header) throws IOException {
        ProgressoEnvios.Estado anterior = progresso.ler(id);
        if (anterior.rondas() >= Wire.MAX_RONDAS) {
            processados.add(id);
            return;
        }
        byte[] hdr = Files.readAllBytes(header);
        byte[] bin = Files.readAllBytes(selados.resolve(id + ".bin"));
        Properties metadados = new Properties();
        try (var input = new java.io.ByteArrayInputStream(hdr)) {
            metadados.load(input);
        }
        long de = Long.parseLong(metadados.getProperty("lsnDe"));
        long ate = Long.parseLong(metadados.getProperty("lsnAte"));
        Catalog.EntradaCatalogo entrada = catalogo.adicionar(id, de, ate, bin.length);
        if (!entrada.subreplicado()) {
            processados.add(id);
            return;
        }
        Envio envio = new Envio(id, hdr, bin);
        envio.ronda = anterior.rondas();
        envio.tentadas.addAll(anterior.tentadas());
        envio.tentadas.addAll(entrada.replicas());
        envios.put(id, envio);
        enviarRonda(envio);
    }

    private void enviarRonda(Envio envio) {
        int confirmadas = catalogo.copias(envio.id).size();
        int faltam = Wire.fatorReplicacao() - confirmadas;
        if (faltam <= 0) {
            terminar(envio);
            return;
        }
        List<String> escolhidas = registry.reserveAndChoose(envio.id, envio.tamanho, faltam, envio.tentadas);
        Set<String> tentadas = new HashSet<>(envio.tentadas);
        tentadas.addAll(escolhidas);
        int ronda = envio.ronda + 1;
        try {
            // Gravar antes do STORE evita repetir a ronda mesmo que o líder pare durante o envio.
            progresso.gravar(envio.id, new ProgressoEnvios.Estado(ronda, tentadas));
        } catch (IOException e) {
            escolhidas.forEach(id -> registry.libertar(id, envio.tamanho));
            eventos.registar("ERRO", "Falha ao gravar a ronda de " + envio.id + ": " + e.getMessage());
            return;
        } finally {
            envio.prazo = System.nanoTime() + Duration.ofMillis(Wire.ACK_TIMEOUT_MS).toNanos();
        }
        envio.ronda = ronda;
        envio.tentadas.addAll(escolhidas);
        eventos.registar("RONDA", envio.id + " " + ronda);
        for (String id : escolhidas) {
            if (hub.publish(Wire.topicoReplica(id), envio.mensagem)) {
                envio.pendentes.add(id);
                eventos.registar("STORE", envio.id + " -> " + id);
            } else {
                registry.libertar(id, envio.tamanho);
            }
        }
        if (envio.pendentes.size() < faltam) subreplicado(envio.id, confirmadas);
    }

    private void receber(String autenticada, String mensagem, long recebidoMs, long recebidoNanos) throws IOException {
        String[] c = mensagem.split(";", -1);
        switch (c[0]) {
            case "ACK" -> {
                long revisao = catalogo.revisao();
                receberAck(autenticada, c, recebidoNanos);
                if (manutencaoAtiva && revisao != catalogo.revisao()) reconciler.sinalizarCatalogo();
            }
            case "HB" -> registry.onHeartbeat(autenticada, Long.parseLong(c[2]), Long.parseLong(c[3]),
                    c.length == 5 ? Long.parseLong(c[4]) : 0, recebidoMs);
            case "RTT" -> registry.medirResposta(autenticada, Long.parseLong(c[1]));
            case "DATA", "MANIFESTO" -> { /* Respostas sem pedido ativo. */ }
            case "POSSE" -> {
                if (manutencaoAtiva) reconciler.receberPosse(autenticada, c, recebidoNanos);
            }
            case "INVENTARIO" -> {
                String lista = c[c.length - 1];
                var chunks = lista.isEmpty() ? Set.<String>of() : new HashSet<>(List.of(lista.split(",")));
                eventos.registar("INVENTARIO", autenticada + " " + chunks.size() + " chunks");
                if (manutencaoAtiva && (c.length == 3 || "0".equals(c[2]))) {
                    reconciler.onInventario(autenticada, chunks);
                }
            }
            default -> throw new IllegalArgumentException("Publicação inesperada");
        }
    }

    private void receberAck(String autenticada, String[] c, long recebidoNanos) {
        String id = c.length > 2 && Wire.idChunkValido(c[2]) ? c[2] : "?";
        if (c.length != 4 || "?".equals(id) || !id.equals(c[3])) {
            rejeitar(id, autenticada, "formato ou hash inválido");
            return;
        }
        if (!autenticada.equals(c[1])) {
            rejeitar(id, autenticada, "id diverge da ligação");
            return;
        }
        Envio envio = envios.get(id);
        if (envio == null || !envio.pendentes.contains(autenticada) || recebidoNanos - envio.prazo >= 0) {
            rejeitar(id, autenticada, "sem STORE pendente dentro do prazo");
            return;
        }
        var anterior = catalogo.obter(id).estado();
        Catalog.EntradaCatalogo entrada;
        try {
            entrada = catalogo.confirmar(id, autenticada);
        } catch (IOException e) {
            rejeitar(id, autenticada, "falha ao persistir catálogo: " + e);
            return;
        }
        envio.pendentes.remove(autenticada);
        registry.confirmarReserva(autenticada, envio.tamanho);
        eventos.registar("ACK", id + " " + autenticada);
        if (anterior != Catalog.Estado.DURAVEL && entrada.estado() == Catalog.Estado.DURAVEL)
            eventos.registar("DURAVEL", id);
        if (envio.reparacao ? envio.pendentes.isEmpty() : !entrada.subreplicado()) terminar(envio);
    }

    private void terminar(Envio envio) {
        for (String id : envio.pendentes) registry.libertar(id, envio.tamanho);
        envio.pendentes.clear();
        envios.remove(envio.id);
        if (envio.reparacao) reparacoesEmCurso--;
        processados.add(envio.id);
        int copias = catalogo.copias(envio.id).size();
        if (copias < Wire.fatorReplicacao()) subreplicado(envio.id, copias);
    }

    private void subreplicado(String id, int copias) {
        eventos.registar("SUBREPLICADO", id + " " + copias + "/" + Wire.R);
    }

    private void rejeitar(String id, String replica, String motivo) {
        eventos.registar("ACK-REJEITADO", id + " " + replica + " " + motivo);
    }

    public String estado() {
        List<Catalog.EntradaCatalogo> chunks = catalogo.snapshot();
        Map<String, Integer> porReplica = new HashMap<>();
        long duraveis = 0;
        long subreplicados = 0;
        long completos = 0;
        long emExcesso = 0;
        int alvo = Wire.fatorReplicacao();
        for (Catalog.EntradaCatalogo chunk : chunks) {
            if (chunk.estado() == Catalog.Estado.DURAVEL) duraveis++;
            int ativas = copiasAtivas(chunk);
            if (ativas < alvo) subreplicados++;
            else if (ativas == alvo) completos++;
            else emExcesso++;
            chunk.replicas().forEach(id -> porReplica.merge(id, 1, Integer::sum));
        }
        StringBuilder texto = new StringBuilder("Chunks SELADO: ").append(chunks.size() - duraveis)
                .append(" · DURAVEL: ").append(duraveis).append(" · subreplicados: ").append(subreplicados)
                .append(" · exatamente R: ").append(completos).append(" · mais de R: ").append(emExcesso)
                .append(" · R: ").append(alvo).append(" · reparações: ").append(reparacoesEmCurso)
                .append(" · manifesto: ").append(manifesto == null ? 0 : manifesto.versao());
        for (ReplicaRegistry.Situacao replica : registry.snapshot()) {
            texto.append("\n").append(replica.id()).append(" · ").append(replica.estado())
                    .append(" · ").append(replica.usados()).append("/").append(replica.quota())
                    .append(" B · manifesto ").append(replica.versaoManifesto()).append(" · ").append(porReplica.getOrDefault(replica.id(), 0)).append(" chunks");
        }
        return texto.toString();
    }

    @Override public void close() {
        if (!encerrado.compareAndSet(false, true)) return;
        if (reconciler != null) reconciler.close();
        try {
            hub.stop(1_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            fila.shutdownNow();
        }
    }
}
