package tpf;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.Set;

public final class E204Falha4Check {
    public static void main(String[] args) throws Exception {
        boolean falha = Boolean.getBoolean("tpf.falha4");

        Catalog.EntradaCatalogo chunk =
            new Catalog.EntradaCatalogo(
                "a".repeat(64), 1, 20, 4112,
                Set.of("A", "B", "C", "D"),
                Catalog.Estado.DURAVEL);

        Map<String, ReplicaRegistry.Situacao> replicas = Map.of(
            "A", situacao("A", ReplicaRegistry.Estado.VIVA),
            "B", situacao("B", ReplicaRegistry.Estado.VIVA),
            "C", situacao("C", ReplicaRegistry.Estado.SUSPEITA),
            "D", situacao("D", ReplicaRegistry.Estado.MORTA)
        );

        Method contar = Reconciler.class.getDeclaredMethod(
            "contar", Catalog.EntradaCatalogo.class, Map.class);
        contar.setAccessible(true);

        int copias = (Integer) contar.invoke(null, chunk, replicas);

        int esperado = falha ? 2 : 3;

        if (copias != esperado) {
            throw new AssertionError(
                "Esperadas " + esperado + " copias, obtidas " + copias);
        }

        if (falha) {
            System.out.println(
                "FALHA 4: replica SUSPEITA excluida; 2 copias contadas");
        } else {
            System.out.println(
                "NORMAL: replica SUSPEITA incluida; 3 copias contadas");
        }

        System.out.println("FALHA 4 CHECK OK");
    }

    private static ReplicaRegistry.Situacao situacao(
            String id, ReplicaRegistry.Estado estado) {
        return new ReplicaRegistry.Situacao(
            id, estado, 8_000_000L, 4112L, 0L,
            1L, 0L, 1L);
    }
}