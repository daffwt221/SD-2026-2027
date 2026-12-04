package tpf;

import java.io.IOException;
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

    public record EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho, Set<String> replicas) {
        public EntradaCatalogo {
            replicas = Set.copyOf(replicas);
            if (!Wire.idChunkValido(chunkId) || lsnDe < 1 || lsnAte < lsnDe || tamanho < 1
                    || replicas.stream().anyMatch(id -> !Wire.idReplicaValido(id))) {
                throw new IllegalArgumentException("Entrada de catálogo inválida");
            }
        }

        public Estado estado() {
            return replicas.size() >= Wire.quorum() ? Estado.DURAVEL : Estado.SELADO;
        }

        public boolean subreplicado() {
            return replicas.size() < Wire.R;
        }

        String linha() {
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                    + String.join(",", new TreeSet<>(replicas)) + ";" + estado();
        }
    }

    private final Path ficheiro;
    private final Map<String, EntradaCatalogo> entradas = new HashMap<>();

    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro.toAbsolutePath();
        if (!Files.exists(ficheiro)) return;
        for (String linha : Files.readAllLines(ficheiro)) {
            String[] c = linha.split(";", -1);
            try {
                if (c.length != 6) throw new IllegalArgumentException("Número de campos inválido");
                Estado.valueOf(c[5]);
                Set<String> replicas = c[4].isEmpty() ? Set.of() : Set.of(c[4].split(",", -1));
                var entrada = new EntradaCatalogo(c[0], Long.parseLong(c[1]), Long.parseLong(c[2]),
                        Long.parseLong(c[3]), replicas);
                if (entradas.putIfAbsent(entrada.chunkId(), entrada) != null)
                    throw new IllegalArgumentException("Chunk duplicado");
            } catch (IllegalArgumentException e) {
                throw new IOException("Catálogo inválido em " + ficheiro, e);
            }
        }
    }

    public synchronized EntradaCatalogo adicionar(String id, long de, long ate, long tamanho) throws IOException {
        EntradaCatalogo anterior = entradas.get(id);
        if (anterior != null) {
            if (anterior.lsnDe() != de || anterior.lsnAte() != ate || anterior.tamanho() != tamanho)
                throw new IOException("Metadados divergentes para " + id);
            return anterior;
        }
        var entrada = new EntradaCatalogo(id, de, ate, tamanho, Set.of());
        gravarAtomico(entrada);
        return entrada;
    }

    public synchronized EntradaCatalogo confirmar(String id, String replica) throws IOException {
        EntradaCatalogo anterior = entradas.get(id);
        if (anterior == null) throw new IllegalArgumentException("Chunk desconhecido");
        if (anterior.replicas().contains(replica)) return anterior;
        Set<String> copias = new TreeSet<>(anterior.replicas());
        copias.add(replica);
        var entrada = new EntradaCatalogo(id, anterior.lsnDe(), anterior.lsnAte(), anterior.tamanho(), copias);
        gravarAtomico(entrada);
        return entrada;
    }

    public synchronized Set<String> copias(String id) {
        EntradaCatalogo entrada = entradas.get(id);
        return entrada == null ? Set.of() : entrada.replicas();
    }

    public synchronized List<EntradaCatalogo> snapshot() {
        return ordenadas(entradas);
    }

    private void gravarAtomico(EntradaCatalogo entrada) throws IOException {
        Map<String, EntradaCatalogo> atualizadas = new HashMap<>(entradas);
        atualizadas.put(entrada.chunkId(), entrada);
        EscritaAtomica.gravar(ficheiro, serializar(atualizadas));
        entradas.put(entrada.chunkId(), entrada);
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
