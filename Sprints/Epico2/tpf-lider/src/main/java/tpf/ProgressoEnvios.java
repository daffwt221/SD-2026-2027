package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Progresso da escrita de cada chunk, separado do catálogo de cópias confirmadas. */
final class ProgressoEnvios {
    record Estado(int rondas, Set<String> tentadas) {
        Estado {
            tentadas = Set.copyOf(tentadas);
            if (rondas < 0 || tentadas.stream().anyMatch(id -> !Wire.idReplicaValido(id))) {
                throw new IllegalArgumentException("Progresso de envio inválido");
            }
        }
    }

    private final Path pasta;

    ProgressoEnvios(Path pasta) {
        this.pasta = pasta;
    }

    Estado ler(String chunkId) throws IOException {
        Path ficheiro = ficheiro(chunkId);
        try {
            String[] campos = Files.readString(ficheiro).strip().split(";", -1);
            if (campos.length != 2) throw new IllegalArgumentException("Número de campos inválido");
            Set<String> tentadas = campos[1].isEmpty() ? Set.of() : Set.of(campos[1].split(",", -1));
            return new Estado(Integer.parseInt(campos[0]), tentadas);
        } catch (NoSuchFileException e) {
            return new Estado(0, Set.of());
        } catch (IllegalArgumentException e) {
            throw new IOException("Progresso de envio inválido em " + ficheiro, e);
        }
    }

    void gravar(String chunkId, Estado estado) throws IOException {
        EscritaAtomica.gravar(ficheiro(chunkId), estado.rondas() + ";"
                + String.join(",", new TreeSet<>(estado.tentadas())) + "\n");
    }

    void importarHistorico(Path eventos, List<Catalog.EntradaCatalogo> catalogo) throws IOException {
        Set<String> antigos = new HashSet<>();
        for (var entrada : catalogo) {
            if (entrada.subreplicado() && Files.notExists(ficheiro(entrada.chunkId()))) antigos.add(entrada.chunkId());
        }
        if (antigos.isEmpty()) return;

        Map<String, Integer> rondas = new HashMap<>();
        Map<String, Set<String>> tentadas = new HashMap<>();
        try (var linhas = Files.newBufferedReader(eventos)) {
            String linha;
            while ((linha = linhas.readLine()) != null) {
                String[] campos = linha.split(";", 3);
                if (campos.length != 3) continue;
                String[] detalhe = campos[2].split(" ", -1);
                String chunkId = detalhe[0];
                if (!antigos.contains(chunkId)) continue;
                if (campos[1].equals("RONDA") && detalhe.length == 2 && detalhe[1].matches("[1-9][0-9]*")) {
                    rondas.merge(chunkId, 1, Integer::sum);
                } else if (campos[1].equals("STORE") && detalhe.length == 3 && "->".equals(detalhe[1])
                        && Wire.idReplicaValido(detalhe[2])) {
                    tentadas.computeIfAbsent(chunkId, id -> new HashSet<>()).add(detalhe[2]);
                }
            }
        } catch (NoSuchFileException e) {
            // Sem histórico, o catálogo antigo não permite saber quantas rondas já foram feitas.
            antigos.forEach(id -> rondas.put(id, Integer.MAX_VALUE));
        }
        for (String id : antigos) {
            gravar(id, new Estado(rondas.getOrDefault(id, 0), tentadas.getOrDefault(id, Set.of())));
        }
    }

    private Path ficheiro(String chunkId) {
        return pasta.resolve(chunkId + ".rondas");
    }
}
