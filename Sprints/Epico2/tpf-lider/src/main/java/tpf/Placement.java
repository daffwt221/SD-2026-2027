package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/** Rendezvous hashing ponderado pelo espaço livre efetivo. */
public final class Placement {
    private Placement() { }

    public record Candidate(String id, long livre) { }

    public static List<String> choose(String chunkId, long tamanho, int count,
                                      List<Candidate> vivas, Set<String> exclude) {
        if (tamanho < 0 || count < 0) throw new IllegalArgumentException("Parâmetros inválidos");
        record Pontuacao(String id, double valor) { }
        List<Pontuacao> pontuadas = new ArrayList<>();
        MessageDigest sha256;
        try {
            sha256 = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        for (Candidate replica : vivas) {
            if (exclude.contains(replica.id()) || replica.livre() < tamanho
                    || replica.livre() - tamanho < Wire.MARGEM_BYTES) continue;
            byte[] digest = sha256.digest((chunkId + "|" + replica.id()).getBytes(StandardCharsets.UTF_8));
            long v = 0;
            for (int i = 0; i < 7; i++) v = (v << 8) | (digest[i] & 0xffL);
            v >>>= 3;
            double u = Math.min(Math.nextDown(1.0), (v + 0.5) * 0x1.0p-53);
            // Ordenar pelo log da pontuação preserva a ordem e evita overflow.
            double pesoLog = Wire.ALFA == 0 ? 0 : Wire.ALFA * Math.log(replica.livre());
            pontuadas.add(new Pontuacao(replica.id(), pesoLog - Math.log(-Math.log(u))));
        }
        pontuadas.sort(Comparator.comparingDouble(Pontuacao::valor).reversed().thenComparing(Pontuacao::id));
        return pontuadas.stream().limit(count).map(Pontuacao::id).toList();
    }
}
