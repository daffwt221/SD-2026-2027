package tpf;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;

public final class Recovery {
    public record Intervalo(long de, long ate) { }

    public record Resultado(List<Registo> registos, Set<String> replicasUsadas,
                            List<String> falhasIntegridade, List<Intervalo> emFalta) { }

    public record ChunkObtido(String replica, byte[] header, byte[] cifra, List<Registo> registos) { }

    private record FetchPendente(String replica, CompletableFuture<String> resposta) { }
    private record Resposta(String replica, String mensagem) { }
    private record ManifestoRecuperado(long versao, Catalog catalogo) { }

    private static final class Recolha {
        final String tipo;
        final String pedido;
        final Set<String> replicas = ConcurrentHashMap.newKeySet();
        final BlockingQueue<Resposta> respostas = new LinkedBlockingQueue<>();

        Recolha(String tipo, String pedido) {
            this.tipo = tipo;
            this.pedido = pedido;
        }
    }

    private final Path pasta;
    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final BiFunction<String, String, Boolean> publicar;
    private final EventosLider eventos;
    private final Manifesto manifesto;
    private final Map<String, FetchPendente> fetches = new ConcurrentHashMap<>();
    private volatile Recolha recolha;

    public Recovery(Path pasta, Catalog catalogo, ReplicaRegistry registry,
                    BiFunction<String, String, Boolean> publicar, EventosLider eventos,
                    Manifesto manifesto) {
        this.pasta = pasta;
        this.catalogo = catalogo;
        this.registry = registry;
        this.publicar = publicar;
        this.eventos = eventos;
        this.manifesto = manifesto;
    }

    /** Corre na thread do hub. A verificação e a espera ficam nas threads que fizeram os pedidos. */
    public boolean onMessage(String id, String mensagem) {
        if (mensagem.startsWith("DATA;")) {
            String[] c = mensagem.split(";", 4);
            if (c.length == 4) {
                FetchPendente pendente = fetches.get(c[2]);
                if (pendente != null && id.equals(c[1]) && id.equals(pendente.replica()))
                    pendente.resposta().complete(mensagem);
            }
            return true;
        }
        if (mensagem.startsWith("INVENTARIO;")) {
            String[] c = mensagem.split(";", 4);
            if (c.length == 4 && id.equals(c[1])) {
                if (c[2].equals("0")) return false;
                aceitarResposta("INVENTARIO", c[2], id, mensagem);
                return true;
            }
        }
        if (mensagem.startsWith("MANIFESTO;")) {
            String[] c = mensagem.split(";", 8);
            if (c.length >= 7) aceitarResposta("MANIFESTO", c.length == 8 ? c[7] : null, id, mensagem);
            return true;
        }
        return false;
    }

    private void aceitarResposta(String tipo, String pedido, String id, String mensagem) {
        Recolha atual = recolha;
        if (atual != null && atual.tipo.equals(tipo) && (pedido == null || atual.pedido.equals(pedido))
                && atual.replicas.add(id)) {
            atual.respostas.add(new Resposta(id, mensagem));
        }
    }

    public List<Registo> recuperar(long lsnDe, long lsnAte) throws IOException, InterruptedException {
        return recuperarComDiagnostico(lsnDe, lsnAte).registos();
    }

    public Resultado recuperarComDiagnostico(long lsnDe, long lsnAte) throws IOException, InterruptedException {
        if (lsnDe < 1 || lsnAte < lsnDe) throw new IllegalArgumentException("Intervalo LSN inválido");
        List<Registo> registos = new ArrayList<>();
        Set<String> replicasUsadas = new LinkedHashSet<>();
        List<String> falhas = new ArrayList<>();
        ChunkCrypto crypto = ChunkCrypto.fromFile(pasta.resolve("master.key"));
        for (var entrada : catalogo.chunksEntre(lsnDe, lsnAte)) {
            var obtido = pedirChunk(catalogo, entrada, false, falhas, crypto);
            if (obtido == null) continue;
            replicasUsadas.add(obtido.replica());
            for (Registo registo : obtido.registos()) {
                if (registo.lsn() >= lsnDe && registo.lsn() <= lsnAte) registos.add(registo);
            }
        }
        List<Intervalo> emFalta = lacunas(registos, lsnDe, lsnAte);
        for (Intervalo intervalo : emFalta) eventos.registar("ERRO", "LSN em falta " + intervalo.de() + ";" + intervalo.ate());
        return new Resultado(List.copyOf(registos), Set.copyOf(replicasUsadas), List.copyOf(falhas), emFalta);
    }

    private static List<Intervalo> lacunas(List<Registo> registos, long de, long ate) {
        List<Intervalo> emFalta = new ArrayList<>();
        long esperado = de;
        for (Registo registo : registos) {
            long lsn = registo.lsn();
            if (lsn > esperado) emFalta.add(new Intervalo(esperado, lsn - 1));
            if (lsn == ate) return List.copyOf(emFalta);
            esperado = lsn + 1;
        }
        emFalta.add(new Intervalo(esperado, ate));
        return List.copyOf(emFalta);
    }

    public ChunkObtido pedirChunk(String chunkId, boolean apenasVivas) throws IOException, InterruptedException {
        var entrada = catalogo.obter(chunkId);
        if (entrada == null) return null;
        return pedirChunk(catalogo, entrada, apenasVivas, new ArrayList<>(), ChunkCrypto.fromFile(pasta.resolve("master.key")));
    }

    private ChunkObtido pedirChunk(Catalog fonte, Catalog.EntradaCatalogo entrada, boolean apenasVivas,
                                  List<String> falhas, ChunkCrypto crypto) throws InterruptedException {
        List<ReplicaRegistry.Situacao> replicas = registry.snapshot().stream()
                .filter(r -> entrada.replicas().contains(r.id()) && r.estado() != ReplicaRegistry.Estado.MORTA)
                .filter(r -> !apenasVivas || r.estado() == ReplicaRegistry.Estado.VIVA)
                .sorted(Comparator.comparingLong(ReplicaRegistry.Situacao::tempoRespostaMs)
                        .thenComparing(ReplicaRegistry.Situacao::id)).toList();
        for (var replica : replicas) {
            ChunkObtido obtido = pedirCopia(fonte, entrada.chunkId(), entrada, replica.id(), falhas, crypto);
            if (obtido != null) return obtido;
        }
        return null;
    }

    private ChunkObtido pedirCopia(Catalog fonte, String id, Catalog.EntradaCatalogo entrada, String replica,
                                   List<String> falhas, ChunkCrypto crypto) throws InterruptedException {
        String resposta = fetch(replica, id);
        if (resposta == null) return null;
        try {
            ChunkObtido obtido = verificarChunk(id, Wire.Data.decode(resposta), replica, crypto);
            if (entrada != null && !coincide(entrada, obtido))
                throw new GeneralSecurityException("Metadados divergentes do catálogo");
            return obtido;
        } catch (IllegalArgumentException | DateTimeException | IOException | GeneralSecurityException e) {
            String falha = id + ";" + replica;
            falhas.add(falha);
            eventos.registar("INTEGRIDADE", falha);
            try {
                fonte.removerReplica(id, replica);
            } catch (IOException erro) {
                eventos.registar("ERRO", "Falha ao retirar a cópia " + falha + ": " + erro.getMessage());
            }
            return null;
        }
    }

    private static boolean coincide(Catalog.EntradaCatalogo entrada, ChunkObtido obtido) {
        return entrada.lsnDe() == primeiroLsn(obtido) && entrada.lsnAte() == ultimoLsn(obtido)
                && entrada.tamanho() == obtido.cifra().length;
    }

    private static long primeiroLsn(ChunkObtido obtido) {
        return obtido.registos().get(0).lsn();
    }

    private static long ultimoLsn(ChunkObtido obtido) {
        return obtido.registos().get(obtido.registos().size() - 1).lsn();
    }

    private String fetch(String replica, String chunkId) throws InterruptedException {
        String pedido = UUID.randomUUID().toString();
        var resposta = new CompletableFuture<String>();
        fetches.put(pedido, new FetchPendente(replica, resposta));
        try {
            if (!publicar.apply(Wire.topicoReplica(replica), new Wire.Fetch(pedido, chunkId).encode())) return null;
            return resposta.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (ExecutionException e) {
            throw new IllegalStateException("Falha ao receber DATA", e);
        } finally {
            fetches.remove(pedido);
        }
    }

    private static ChunkObtido verificarChunk(String chunkId, Wire.Data data, String replica, ChunkCrypto crypto)
            throws IOException, GeneralSecurityException {
        if (!replica.equals(data.replica()) || !chunkId.equals(data.chunkId()))
            throw new GeneralSecurityException("DATA não corresponde ao chunk pedido");
        // ChunkCrypto.open verifica SHA-256 antes de preparar a decifragem e validar a tag GCM.
        byte[] plain = crypto.open(new Sealed(data.chunkId(), data.versaoChave(), data.salt(),
                data.nonce(), data.dados()));
        List<Registo> registos = Chunk.ler(plain);
        if (registos.isEmpty()) throw new GeneralSecurityException("Chunk sem registos");
        long de = registos.get(0).lsn();
        long ate = registos.get(registos.size() - 1).lsn();
        long esperado = de;
        for (Registo registo : registos) {
            if (registo.lsn() != esperado++) throw new GeneralSecurityException("LSN não sequenciais");
        }
        byte[] header = obterHeader(de, ate, data, plain.length);
        return new ChunkObtido(replica, header, data.dados(), registos);
    }

    private static byte[] obterHeader(long de, long ate, Wire.Data data, int tamanho)
            throws IOException, GeneralSecurityException {
        var base64 = Base64.getEncoder();
        String header = "lsnDe=" + de + "\nlsnAte=" + ate
                + "\nkeyVersion=" + data.versaoChave() + "\nsalt=" + base64.encodeToString(data.salt())
                + "\nnonce=" + base64.encodeToString(data.nonce()) + "\ntamanhoPlaintext=" + tamanho + "\n";
        if (data.header() == null) return header.getBytes(StandardCharsets.US_ASCII);
        var original = new Properties();
        original.load(new ByteArrayInputStream(data.header()));
        var decoder = Base64.getDecoder();
        if (Long.parseLong(original.getProperty("lsnDe")) != de
                || Long.parseLong(original.getProperty("lsnAte")) != ate
                || Integer.parseInt(original.getProperty("keyVersion")) != data.versaoChave()
                || Integer.parseInt(original.getProperty("tamanhoPlaintext")) != tamanho
                || !Arrays.equals(decoder.decode(original.getProperty("salt", "")), data.salt())
                || !Arrays.equals(decoder.decode(original.getProperty("nonce", "")), data.nonce())) {
            throw new GeneralSecurityException("Cabeçalho da réplica diverge dos dados verificados");
        }
        return data.header();
    }

    /** Chamado no arranque, antes de o selador e o reconciliador começarem a escrever. */
    public synchronized long recuperarTudo() throws IOException, InterruptedException {
        ChunkCrypto crypto = ChunkCrypto.fromFile(pasta.resolve("master.key"));
        ManifestoRecuperado selecionado = selecionarManifesto(crypto);
        Catalog recuperado = selecionado.catalogo();

        List<Wire.Inventario> inventarios = recolherInventarios(recuperado);
        Map<String, ChunkObtido> posteriores = Boolean.getBoolean("tpf.falha5")
                ? Map.of() : recuperarPosteriores(recuperado, inventarios, crypto);
        recuperado.reterDuraveis();


        Path temporaria = Files.createTempDirectory(pasta, ".recuperacao-");
        try {
            List<Registo> registos = new ArrayList<>();
            for (var entrada : recuperado.snapshot()) {
                ChunkObtido obtido = posteriores.get(entrada.chunkId());
                if (obtido == null) obtido = pedirChunk(recuperado, entrada, false, new ArrayList<>(), crypto);
                if (obtido == null) {
                    String falta = entrada.chunkId() + ";" + entrada.lsnDe() + ";" + entrada.lsnAte();
                    eventos.registar("ERRO", falta);
                    throw new IOException("Sem cópia válida para " + falta);
                }
                EscritaAtomica.gravar(temporaria.resolve(entrada.chunkId() + ".bin"), obtido.cifra());
                EscritaAtomica.gravar(temporaria.resolve(entrada.chunkId() + ".hdr"), obtido.header());
                registos.addAll(obtido.registos());
            }
            long ultimo = registos.isEmpty() ? 0 : registos.get(registos.size() - 1).lsn();

            manifesto.restaurarVersao(selecionado.versao());
            instalarSelados(temporaria);
            Path log = pasta.resolve("registos.log");
            guardarLacunas(log, registos, ultimo);
            EscritaAtomica.gravar(log, Chunk.serializar(registos));
            // O catálogo é o último ficheiro instalado, pelo qual o arranque decide se precisa de repetir.
            catalogo.deManifesto(recuperado.paraManifesto());
            eventos.registar("RECUPERADO", (registos.isEmpty() ? 0 : registos.get(0).lsn())
                    + ";" + ultimo + ";" + registos.size());
            apagarDesconhecidos(recuperado, inventarios);
            return ultimo;
        } finally {
            if (Files.isDirectory(temporaria)) {
                try (var ficheiros = Files.newDirectoryStream(temporaria)) {
                    for (Path ficheiro : ficheiros) Files.deleteIfExists(ficheiro);
                }
                Files.deleteIfExists(temporaria);
            }
        }
    }

    private void guardarLacunas(Path log, List<Registo> registos, long ultimo) throws IOException {
        Path ficheiro = LacunasLsn.ficheiro(log);
        var texto = new StringBuilder();
        if (ultimo > 0) {
            for (Intervalo intervalo : lacunas(registos, 1, ultimo)) {
                texto.append(intervalo.de()).append(';').append(intervalo.ate()).append('\n');
                eventos.registar("ERRO", "LSN em falta " + intervalo.de() + ";" + intervalo.ate());
            }
        }
        if (!texto.isEmpty() || Files.exists(ficheiro)) EscritaAtomica.gravar(ficheiro, texto.toString());
    }

    private ManifestoRecuperado selecionarManifesto(ChunkCrypto crypto) throws IOException, InterruptedException {
        String pedido = UUID.randomUUID().toString();
        String consulta = new Wire.PedidoManifesto(pedido).encode();
        List<Resposta> respostas = recolher("MANIFESTO", pedido, consulta, Wire.ESPERA_MANIFESTO_MS);
        ManifestoRecuperado melhor = null;
        for (Resposta resposta : respostas) {
            try {
                var candidato = Wire.Manifesto.decode(resposta.mensagem());
                Catalog aberto = Manifesto.abrir(candidato, crypto);
                if (melhor == null || candidato.versao() > melhor.versao()) {
                    melhor = new ManifestoRecuperado(candidato.versao(), aberto);
                    if (Boolean.getBoolean("tpf.falha5")) break;
                }
            } catch (IllegalArgumentException | GeneralSecurityException e) {
                eventos.registar("MANIFESTO-IGNORADO", resposta.replica() + ";" + e.getMessage());
            }
        }
        if (melhor == null) throw new IOException("Nenhum manifesto válido recebido das réplicas");
        eventos.registar("MANIFESTO-RECUPERADO", Long.toString(melhor.versao()));
        return melhor;
    }

    private List<Wire.Inventario> recolherInventarios(Catalog recuperado) throws IOException, InterruptedException {
        String pedido = UUID.randomUUID().toString();
        String consulta = new Wire.PedidoInventario(pedido).encode();
        List<Wire.Inventario> inventarios = new ArrayList<>();
        for (Resposta resposta : recolher("INVENTARIO", pedido, consulta, Wire.ACK_TIMEOUT_MS)) {
            Wire.Inventario inventario;
            try {
                inventario = Wire.Inventario.decode(resposta.mensagem());
            } catch (IllegalArgumentException e) {
                eventos.registar("ERRO", "Inventário inválido de " + resposta.replica());
                continue;
            }
            inventarios.add(inventario);
            Set<String> presentes = Set.copyOf(inventario.chunkIds());
            for (var entrada : recuperado.snapshot()) {
                if (presentes.contains(entrada.chunkId())) recuperado.adicionarReplica(entrada.chunkId(), resposta.replica());
                else recuperado.removerReplica(entrada.chunkId(), resposta.replica());
            }
            eventos.registar("INVENTARIO", resposta.replica() + " " + presentes.size() + " chunks");
        }
        return inventarios;
    }

    private Map<String, ChunkObtido> recuperarPosteriores(Catalog recuperado, List<Wire.Inventario> inventarios,
                                                          ChunkCrypto crypto) throws IOException, InterruptedException {
        Map<String, Set<String>> anunciados = new TreeMap<>();
        for (var inventario : inventarios) {
            for (String id : inventario.chunkIds()) {
                var entrada = recuperado.obter(id);
                if (entrada == null || entrada.estado() == Catalog.Estado.SELADO)
                    anunciados.computeIfAbsent(id, ignorado -> new TreeSet<>()).add(inventario.replica());
            }
        }

        Map<String, ChunkObtido> posteriores = new HashMap<>();
        int quorum = Wire.quorum();
        for (var anuncio : anunciados.entrySet()) {
            if (anuncio.getValue().size() < quorum) continue;
            String id = anuncio.getKey();
            var anterior = recuperado.obter(id);
            Set<String> verificadas = new LinkedHashSet<>();
            ChunkObtido confirmado = null;
            List<String> falhas = new ArrayList<>();
            for (String replica : anuncio.getValue()) {
                ChunkObtido copia = pedirCopia(recuperado, id, anterior, replica, falhas, crypto);
                if (copia == null) continue;
                if (confirmado == null) confirmado = copia;
                if (!confirmado.registos().equals(copia.registos()) || !Arrays.equals(confirmado.cifra(), copia.cifra()))
                    continue;
                verificadas.add(replica);
                if (verificadas.size() == quorum) break;
            }
            if (verificadas.size() < quorum) continue;
            long de = primeiroLsn(confirmado);
            long ate = ultimoLsn(confirmado);
            if (recuperado.chunksEntre(de, ate).stream().anyMatch(entrada -> !entrada.chunkId().equals(id))) {
                eventos.registar("ERRO", "Chunk de inventário " + id + " sobrepõe LSN do catálogo");
                continue;
            }
            var entrada = recuperado.adicionar(id, de, ate, confirmado.cifra().length);
            for (String replica : entrada.replicas()) {
                if (!verificadas.contains(replica)) recuperado.removerReplica(id, replica);
            }
            for (String replica : verificadas) recuperado.confirmar(id, replica);
            posteriores.put(id, confirmado);
            eventos.registar("RECUPERADO-POR-QUORUM", id + ";" + de + ";" + ate);
        }
        return posteriores;
    }

    private List<Resposta> recolher(String tipo, String pedido, String consulta, long timeoutMs)
            throws InterruptedException {
        var janela = new Recolha(tipo, pedido);
        recolha = janela;
        try {
            long inicio = System.nanoTime();
            long prazo = inicio + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            long intervalo = TimeUnit.MILLISECONDS.toNanos(Math.min(500, Math.max(1, timeoutMs / 4)));
            long proximaConsulta = inicio;
            List<Resposta> respostas = new ArrayList<>();
            while (true) {
                long agora = System.nanoTime();
                if (prazo - agora <= 0) return respostas;
                if (proximaConsulta - agora <= 0) {
                    // Réplicas a religar podem ainda não ter subscrito tpf-ctl no primeiro envio.
                    publicar.apply(Wire.TOPICO_CONTROLO, consulta);
                    proximaConsulta = agora + intervalo;
                }
                long espera = Math.min(prazo, proximaConsulta) - System.nanoTime();
                Resposta resposta = janela.respostas.poll(Math.max(0, espera), TimeUnit.NANOSECONDS);
                if (resposta != null) respostas.add(resposta);
            }
        } finally {
            recolha = null;
        }
    }

    private void instalarSelados(Path temporaria) throws IOException {
        Path selados = pasta.resolve("selados");
        if (Files.exists(selados)) {
            Path anterior = pasta.resolve("selados-antes-recuperacao-" + UUID.randomUUID());
            Files.move(selados, anterior, StandardCopyOption.ATOMIC_MOVE);
        }
        Files.move(temporaria, selados, StandardCopyOption.ATOMIC_MOVE);
    }

    private void apagarDesconhecidos(Catalog recuperado, List<Wire.Inventario> inventarios) {
        for (var inventario : inventarios) {
            for (String id : inventario.chunkIds()) {
                if (recuperado.obter(id) == null
                        && publicar.apply(Wire.topicoReplica(inventario.replica()), new Wire.Delete(id).encode())) {
                    eventos.registar("REMOVIDO", id + ";" + inventario.replica());
                }
            }
        }
    }
}
