package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/** Lacunas identificadas quando uma recuperação encontra LSN duráveis depois de LSN perdidos. */
final class LacunasLsn {
    private LacunasLsn() { }

    static Path ficheiro(Path log) {
        return log.resolveSibling("recuperacao-lacunas.txt");
    }

    static Map<Long, Long> ler(Path log) throws IOException {
        Path ficheiro = ficheiro(log);
        Map<Long, Long> lacunas = new HashMap<>();
        long ultimo = 0;
        if (!Files.exists(ficheiro)) return Map.of();
        for (String linha : Files.readAllLines(ficheiro)) {
            String[] campos = linha.split(";", -1);
            try {
                if (campos.length != 2) throw new IllegalArgumentException("Número de campos inválido");
                long de = Long.parseLong(campos[0]);
                long ate = Long.parseLong(campos[1]);
                if (de <= ultimo || ate < de) throw new IllegalArgumentException("Intervalo inválido");
                lacunas.put(de, ate);
                ultimo = ate;
            } catch (IllegalArgumentException e) {
                throw new IOException("Lacunas de LSN inválidas em " + ficheiro, e);
            }
        }
        return Map.copyOf(lacunas);
    }

    static boolean segue(long esperado, long atual, Map<Long, Long> lacunas) {
        return atual == esperado || atual > esperado && Long.valueOf(atual - 1).equals(lacunas.get(esperado));
    }
}
