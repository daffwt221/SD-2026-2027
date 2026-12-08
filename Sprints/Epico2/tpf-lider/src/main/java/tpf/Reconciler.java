package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;

final class Reconciler implements AutoCloseable {
    private record PossePendente(String replica, DesafiosPosse.Desafio desafio, long prazo) { }

    private final Path selados;
    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final EventosLider eventos;
    private final PubSubHub hub;
    private final ChunkDispatcher dispatcher;
    private final Manifesto manifesto;
    private final Recovery recovery;
    private final DesafiosPosse desafios;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(tarefa -> {
        Thread thread = new Thread(tarefa, "reconciliacao");
        thread.setDaemon(true);
        return thread;
    });
    private final Map<String, PossePendente> posses = new ConcurrentHashMap<>();
    private final AtomicBoolean publicacaoPedida = new AtomicBoolean();
    private long publicacaoMs;
    private long revisaoPublicada = -1;

    Reconciler(Path selados, Catalog catalogo, ReplicaRegistry registry, EventosLider eventos,
               PubSubHub hub, ChunkDispatcher dispatcher, Manifesto manifesto, Recovery recovery,
               DesafiosPosse desafios) {
        this.selados = selados;
        this.catalogo = catalogo;
        this.registry = registry;
        this.eventos = eventos;
        this.hub = hub;
        this.dispatcher = dispatcher;
        this.manifesto = manifesto;
        this.recovery = recovery;
        this.desafios = desafios;
    }

    void iniciar() {
        executor.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS,
                TimeUnit.MILLISECONDS);
    }

    private void ronda() {
        try {
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            publicarManifesto();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            eventos.registar("ERRO", "Reconciliação: " + e);
        }
    }

    private Map<String, ReplicaRegistry.Situacao> replicas() {
        return registry.snapshot().stream().collect(Collectors.toMap(ReplicaRegistry.Situacao::id,
                Function.identity()));
    }

    private static int contar(Catalog.EntradaCatalogo chunk, Map<String, ReplicaRegistry.Situacao> replicas) {
        return (int) chunk.replicas().stream().filter(id -> {
            var replica = replicas.get(id);
            if (replica == null || replica.estado() == ReplicaRegistry.Estado.MORTA) return false;
            return !Boolean.getBoolean("tpf.falha4") || replica.estado() == ReplicaRegistry.Estado.VIVA;
        }).count();
    }

    private void repararSubreplicados() throws Exception {
        var replicas = replicas();
        var ordem = catalogo.snapshot().stream().filter(c -> contar(c, replicas) < Wire.fatorReplicacao())
                .sorted(Comparator.comparingInt(c -> contar(c, replicas))).toList();
        int ensaiadas = 0;
        for (var chunk : ordem) {
            if (ensaiadas >= Wire.REPARACOES_POR_RONDA) break;
            if (dispatcher.temEnvio(chunk.chunkId()).get()) continue;
            eventos.registar("SUBREPLICADO", chunk.chunkId() + ";" + contar(chunk, replicas));
            int livres = (int) replicas.values().stream().filter(r -> r.estado() != ReplicaRegistry.Estado.MORTA
                    && !chunk.replicas().contains(r.id())
                    && r.quota() - r.usados() - r.reservados() >= chunk.tamanho() + Wire.MARGEM_BYTES).count();
            if (livres == 0) continue;
            ensaiadas++;
            byte[] hdr;
            byte[] bin;
            String origem;
            String id = chunk.chunkId();
            Path header = selados.resolve(id + ".hdr");
            Path cifra = selados.resolve(id + ".bin");
            if (Files.isRegularFile(header) && Files.isRegularFile(cifra)) {
                hdr = Files.readAllBytes(header);
                bin = Files.readAllBytes(cifra);
                if (!id.equals(java.util.HexFormat.of().formatHex(DesafiosPosse.sha256().digest(bin)))) {
                    eventos.registar("ERRO", "Cifra local inválida: " + id);
                    continue;
                }
                origem = "selados";
            } else {
                var obtido = recovery.pedirChunk(id, true);
                if (obtido == null) continue;
                hdr = obtido.header();
                bin = obtido.cifra();
                origem = obtido.replica();
            }
            dispatcher.reparar(id, hdr, bin, origem).get();
        }
    }

    private void removerExcesso() throws Exception {
        for (var chunk : catalogo.snapshot()) {
            if (chunk.replicas().size() > Wire.fatorReplicacao()) {
                dispatcher.removerExcesso(chunk.chunkId()).get();
            }
        }
    }

    private void desafiarPosse() throws IOException {
        var candidatas = new ArrayList<>(catalogo.snapshot());
        Collections.shuffle(candidatas);
        var replicas = replicas();
        for (var chunk : candidatas) {
            List<String> vivas = new ArrayList<>();
            for (String id : chunk.replicas()) {
                var replica = replicas.get(id);
                if (replica != null && replica.estado() == ReplicaRegistry.Estado.VIVA) vivas.add(id);
            }
            if (vivas.isEmpty()) continue;
            String chunkId = chunk.chunkId();
            Path bin = selados.resolve(chunkId + ".bin");
            if (Files.isRegularFile(bin)) {
                byte[] cifra = Files.readAllBytes(bin);
                if (chunkId.equals(java.util.HexFormat.of().formatHex(DesafiosPosse.sha256().digest(cifra)))) {
                    desafios.preparar(chunkId, cifra);
                }
            }
            var desafio = desafios.retirar(chunkId);
            if (desafio == null) continue;
            Collections.shuffle(vivas);
            String replica = vivas.get(0);
            String pedido = UUID.randomUUID().toString();
            long prazo = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Wire.ACK_TIMEOUT_MS);
            posses.put(pedido, new PossePendente(replica, desafio, prazo));
            String mensagem = "POSSE?;" + pedido + ";" + chunkId + ";" + desafio.inicio()
                    + ";" + desafio.comprimento() + ";" + desafio.nonce();
            hub.publish(Wire.topicoReplica(replica), mensagem);
            break;
        }
    }

    void receberPosse(String replica, String[] campos, long recebidoNanos) throws IOException {
        if (campos.length != 4) return;
        var pendente = posses.get(campos[2]);
        if (pendente == null || !pendente.replica().equals(replica)) return;
        if (!posses.remove(campos[2], pendente)) return;
        boolean valida;
        try {
            var b64 = Base64.getDecoder();
            valida = recebidoNanos - pendente.prazo() < 0 && MessageDigest.isEqual(
                    b64.decode(campos[3]), b64.decode(pendente.desafio().esperado()));
        } catch (IllegalArgumentException e) {
            valida = false;
        }
        if (!valida) invalidar(pendente);
    }

    void expirarPosses(long agora) throws IOException {
        for (var entrada : posses.entrySet()) {
            var pendente = entrada.getValue();
            if (agora - pendente.prazo() >= 0 && posses.remove(entrada.getKey(), pendente)) invalidar(pendente);
        }
    }

    private void invalidar(PossePendente pendente) throws IOException {
        String chunk = pendente.desafio().chunkId();
        eventos.registar("POSSE_FALHOU", chunk + ";" + pendente.replica());
        catalogo.removerReplica(chunk, pendente.replica());
        hub.publish(Wire.topicoReplica(pendente.replica()), "DELETE;" + chunk);
    }

    void onInventario(String replica, Set<String> chunks) throws IOException {
        var situacao = replicas().get(replica);
        if (situacao != null && situacao.estado() == ReplicaRegistry.Estado.MORTA && situacao.ultimoHeartbeat() > 0) {
            eventos.registar("REGRESSO", replica);
        }
        for (var entrada : catalogo.snapshot()) {
            if (entrada.replicas().contains(replica) && !chunks.contains(entrada.chunkId())
                    && catalogo.removerReplica(entrada.chunkId(), replica) != null) {
                eventos.registar("COPIA_AUSENTE", entrada.chunkId() + ";" + replica);
            }
        }
        for (String id : chunks) {
            var entrada = catalogo.obter(id);
            if (entrada == null) {
                if (!Files.isRegularFile(selados.resolve(id + ".hdr"))) apagar(id, replica);
            } else if (!entrada.replicas().contains(replica)) {
                catalogo.adicionarReplica(id, replica);
                eventos.registar("COPIA_CONFIRMADA", id + ";" + replica);
            }
        }
    }

    boolean apagar(String chunk, String replica) throws IOException {
        if (hub.publish(Wire.topicoReplica(replica), "DELETE;" + chunk)) {
            catalogo.removerReplica(chunk, replica);
            eventos.registar("REMOVIDO", chunk + ";" + replica);
            return true;
        }
        return false;
    }

    void sinalizarCatalogo() {
        if (executor.isShutdown() || !publicacaoPedida.compareAndSet(false, true)) return;
        try {
            executor.execute(() -> {
                publicacaoPedida.set(false);
                try {
                    publicarManifesto();
                } catch (Exception e) {
                    eventos.registar("ERRO", "Publica??o do manifesto: " + e);
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException encerrado) {
            publicacaoPedida.set(false);
        }
    }

    private void publicarManifesto() throws Exception {
        var vivas = registry.snapshot().stream().filter(r -> r.estado() == ReplicaRegistry.Estado.VIVA).toList();
        if (vivas.isEmpty()) return;
        long revisao = catalogo.revisao();
        long agora = System.currentTimeMillis();
        boolean desatualizada = vivas.stream().anyMatch(r -> r.versaoManifesto() < manifesto.versao());
        if (!desatualizada && revisao == revisaoPublicada && agora - publicacaoMs < Wire.MANIFESTO_MS) return;
        String mensagem = manifesto.criar(catalogo.paraManifesto());
        for (var replica : vivas) hub.publish(Wire.topicoReplica(replica.id()), mensagem);
        eventos.registar("MANIFESTO", Long.toString(manifesto.versao()));
        revisaoPublicada = revisao;
        publicacaoMs = agora;
    }

    @Override public void close() {
        executor.shutdownNow();
    }
}
