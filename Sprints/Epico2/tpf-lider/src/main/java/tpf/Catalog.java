package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

public final class Catalog {
    public enum Estado { SELADO, DURAVEL }

    public record EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho, Set<String> replicas,
                                  Estado estado) {
        public EntradaCatalogo {
            replicas = Set.copyOf(replicas);
            if (!Wire.idChunkValido(chunkId) || lsnDe < 1 || lsnAte < lsnDe || tamanho < 1 || estado == null
                    || replicas.stream().anyMatch(id -> !Wire.idReplicaValido(id))) {
                throw new IllegalArgumentException("Entrada de catálogo inválida");
            }
        }

        public EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho, Set<String> replicas) {
            this(chunkId, lsnDe, lsnAte, tamanho, replicas,
                    replicas.size() >= Wire.quorum() ? Estado.DURAVEL : Estado.SELADO);
        }

        public boolean subreplicado() {
            return replicas.size() < Wire.fatorReplicacao();
        }

        String linha() {
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                    + String.join(",", new TreeSet<>(replicas)) + ";" + estado;
        }
    }

    private final Path ficheiro;
    private Map<String, EntradaCatalogo> entradas;
    private long revisao;

    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro.toAbsolutePath();
        try {
            entradas = Files.exists(ficheiro) ? interpretar(Files.readString(ficheiro)) : new HashMap<>();
        } catch (IllegalArgumentException e) {
            throw new IOException("Catálogo inválido em " + ficheiro, e);
        }
    }

    private Catalog(Map<String, EntradaCatalogo> entradas) {
        // Durante o arranque, o catálogo recuperado fica em memória até o log estar pronto.
        this.ficheiro = null;
        this.entradas = entradas;
    }

    public synchronized EntradaCatalogo adicionar(String id, long de, long ate, long tamanho) throws IOException {
        EntradaCatalogo anterior = entradas.get(id);
        if (anterior != null) {
            if (anterior.lsnDe() != de || anterior.lsnAte() != ate || anterior.tamanho() != tamanho)
                throw new IOException("Metadados divergentes para " + id);
            return anterior;
        }
        var entrada = new EntradaCatalogo(id, de, ate, tamanho, Set.of());
        gravarEntrada(entrada);
        return entrada;
    }

    public synchronized EntradaCatalogo confirmar(String id, String replica) throws IOException {
        EntradaCatalogo anterior = entradas.get(id);
        if (anterior == null) throw new IllegalArgumentException("Chunk desconhecido");
        Set<String> copias = new TreeSet<>(anterior.replicas());
        copias.add(replica);
        Estado estado = copias.size() >= Wire.quorum() ? Estado.DURAVEL : anterior.estado();
        return atualizarCopias(anterior, copias, estado);
    }

    public synchronized EntradaCatalogo adicionarReplica(String id, String replica) throws IOException {
        EntradaCatalogo anterior = entradas.get(id);
        if (anterior == null || anterior.replicas().contains(replica)) return anterior;
        Set<String> copias = new TreeSet<>(anterior.replicas());
        copias.add(replica);
        return atualizarCopias(anterior, copias, anterior.estado());
    }

    public synchronized EntradaCatalogo removerReplica(String id, String replica) throws IOException {
        EntradaCatalogo anterior = entradas.get(id);
        if (anterior == null || !anterior.replicas().contains(replica)) return anterior;
        Set<String> copias = new TreeSet<>(anterior.replicas());
        copias.remove(replica);
        return atualizarCopias(anterior, copias, anterior.estado());
    }

    public synchronized EntradaCatalogo obter(String id) {
        return entradas.get(id);
    }

    public synchronized Set<String> copias(String id) {
        EntradaCatalogo entrada = entradas.get(id);
        return entrada == null ? Set.of() : entrada.replicas();
    }

    public int copiasNaoMortas(String id, ReplicaRegistry registry) {
        Set<String> copias = copias(id);
        return (int) registry.snapshot().stream()
                .filter(r -> r.estado() != ReplicaRegistry.Estado.MORTA && copias.contains(r.id())).count();
    }

    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        return ordenadas(entradas).stream()
                .filter(entrada -> entrada.lsnAte() >= lsnDe && entrada.lsnDe() <= lsnAte).toList();
    }

    public synchronized List<EntradaCatalogo> snapshot() {
        return ordenadas(entradas);
    }

    public synchronized long revisao() {
        return revisao;
    }

    public synchronized byte[] paraManifesto() {
        return serializar(entradas).getBytes(StandardCharsets.UTF_8);
    }

    public synchronized void deManifesto(byte[] dados) throws IOException {
        instalar(lerManifesto(dados).entradas);
    }

    static Catalog lerManifesto(byte[] dados) {
        return new Catalog(interpretar(new String(dados, StandardCharsets.UTF_8)));
    }

    synchronized void reterDuraveis() throws IOException {
        Map<String, EntradaCatalogo> recuperaveis = new HashMap<>(entradas);
        recuperaveis.values().removeIf(entrada -> entrada.estado() != Estado.DURAVEL);
        instalar(recuperaveis);
    }

    private EntradaCatalogo atualizarCopias(EntradaCatalogo anterior, Set<String> copias, Estado estado)
            throws IOException {
        if (estado == anterior.estado() && copias.equals(anterior.replicas())) return anterior;
        var atual = new EntradaCatalogo(anterior.chunkId(), anterior.lsnDe(), anterior.lsnAte(),
                anterior.tamanho(), copias, estado);
        gravarEntrada(atual);
        return atual;
    }

    private void gravarEntrada(EntradaCatalogo entrada) throws IOException {
        Map<String, EntradaCatalogo> atualizadas = new HashMap<>(entradas);
        atualizadas.put(entrada.chunkId(), entrada);
        instalar(atualizadas);
    }

    private void instalar(Map<String, EntradaCatalogo> atualizadas) throws IOException {
        if (ficheiro != null) EscritaAtomica.gravar(ficheiro, serializar(atualizadas));
        entradas = atualizadas;
        revisao++;
    }

    private static Map<String, EntradaCatalogo> interpretar(String dados) {
        Map<String, EntradaCatalogo> valores = new HashMap<>();
        for (String linha : dados.lines().toList()) {
            String[] c = linha.split(";", -1);
            if (c.length != 6) throw new IllegalArgumentException("Número de campos inválido");
            Set<String> replicas = c[4].isEmpty() ? Set.of() : Set.of(c[4].split(",", -1));
            var entrada = new EntradaCatalogo(c[0], Long.parseLong(c[1]), Long.parseLong(c[2]),
                    Long.parseLong(c[3]), replicas, Estado.valueOf(c[5]));
            if (valores.putIfAbsent(entrada.chunkId(), entrada) != null)
                throw new IllegalArgumentException("Chunk duplicado");
        }
        long ultimo = 0;
        for (EntradaCatalogo entrada : ordenadas(valores)) {
            if (entrada.lsnDe() <= ultimo) throw new IllegalArgumentException("LSN sobrepostos no catálogo");
            ultimo = entrada.lsnAte();
        }
        return valores;
    }

    private static String serializar(Map<String, EntradaCatalogo> valores) {
        StringBuilder texto = new StringBuilder();
        for (EntradaCatalogo entrada : ordenadas(valores)) texto.append(entrada.linha()).append('\n');
        return texto.toString();
    }

    private static List<EntradaCatalogo> ordenadas(Map<String, EntradaCatalogo> valores) {
        return valores.values().stream().sorted(Comparator.comparingLong(EntradaCatalogo::lsnDe)
                .thenComparing(EntradaCatalogo::chunkId)).toList();
    }
}
