package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

public final class E204Falha1Check {

    public static void main(String[] args) throws Exception {
        boolean falha = Boolean.getBoolean("tpf.falha1");

        Path pasta = Files.createTempDirectory("tpf-falha1-");

        ReplicaRegistry registry = new ReplicaRegistry(
                new EventosLider(pasta.resolve("eventos.txt")));

        registry.adicionar("A");

        registry.onHeartbeat(
                "A", 0, Wire.MARGEM_BYTES + 100, 0);

        List<String> primeira =
                registry.reserveAndChoose("chunk1", 80, 1, Set.of());

        long reserva1 = registry.snapshot().get(0).reservados();

        List<String> segunda =
                registry.reserveAndChoose("chunk2", 80, 1, Set.of());

        long reserva2 = registry.snapshot().get(0).reservados();

        if (!primeira.equals(List.of("A"))) {
            throw new AssertionError("Primeira reserva falhou");
        }

        if (falha) {
            if (!segunda.equals(List.of("A"))
                    || reserva1 != 0 || reserva2 != 0) {
                throw new AssertionError(
                        "Falha 1 nao reproduzida corretamente");
            }

            System.out.println(
                    "FALHA 1 ATIVA: segunda escolha aceite sem reserva");

        } else {
            if (!segunda.isEmpty()
                    || reserva1 != 80 || reserva2 != 80) {
                throw new AssertionError(
                        "Protecao de reservas nao funcionou");
            }

            System.out.println(
                    "NORMAL: segunda reserva recusada corretamente");
        }

        System.out.println("FALHA 1 CHECK OK");
    }
}