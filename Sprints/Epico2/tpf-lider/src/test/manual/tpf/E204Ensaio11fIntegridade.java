package tpf;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public final class E204Ensaio11fIntegridade {

    public static void main(String[] args) throws Exception {
        if (args.length != 1)
            throw new IllegalArgumentException("Uso: <raiz11f>");

        System.setProperty("tpf.ack.timeout.ms", "1200");
        System.setProperty("tpf.periodo.hb.ms", "150");

        Path raiz = Path.of(args[0]);
        Path cenario = raiz.resolve("cenario-corrupcao");
        Path recuperado = cenario.resolve("lider-recuperado");

        List<String> entradas = Files.readAllLines(
                recuperado.resolve("catalogo.txt")).stream()
                .filter(s -> s.matches("^[0-9a-f]{64};.*"))
                .sorted(Comparator.comparingLong(
                        s -> Long.parseLong(s.split(";", -1)[1])))
                .toList();

        if (entradas.size() != 10)
            throw new AssertionError("Esperados 10 chunks");

        testar(cenario, recuperado, "B", entradas.get(0), 1, 20);
        testar(cenario, recuperado, "C", entradas.get(1), 21, 40);

        System.out.println(
                "11F INTEGRIDADE OK: B e C rejeitadas corretamente");
    }

    private static void testar(
            Path cenario, Path recuperado,
            String replica, String entrada,
            long de, long ate) throws Exception {

        String chunk = entrada.split(";", -1)[0];
        Path prova = cenario.resolve("prova-integridade-" + replica);

        if (Files.exists(prova))
            throw new IllegalStateException(
                    "A prova de " + replica + " ja existe");

        Files.createDirectory(prova);

        for (String nome : List.of(
                "master.key", "replicas.txt", "catalogo.txt")) {
            Files.copy(recuperado.resolve(nome), prova.resolve(nome));
        }

        Process processo = null;

        try (ChunkDispatcher lider = new ChunkDispatcher(prova, 0)) {
            lider.prepararManutencao();
            lider.iniciarHub();

            processo = new ProcessBuilder(
                    java(),
                    "-Dtpf.periodo.hb.ms=150",
                    "-Dtpf.backoff.min.ms=100",
                    "-Dtpf.backoff.max.ms=400",
                    "-cp", classpath(),
                    "tpf.ReplicaService",
                    replica,
                    "ws://127.0.0.1:" + lider.porto(),
                    "8000000")
                    .directory(cenario.resolve(replica).toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(
                            prova.resolve("replica-console.txt").toFile()))
                    .start();

            long limite = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(20);

            while (lider.estado().lines()
                    .filter(s -> s.contains("VIVA")).count() != 1) {

                if (System.nanoTime() >= limite)
                    throw new AssertionError(
                            "Timeout: replica " + replica);

                Thread.sleep(100);
            }

            Recovery.Resultado resultado = lider.recuperar(de, ate);

            String falha = chunk + ";" + replica;

            if (!resultado.falhasIntegridade().contains(falha)) {
                throw new AssertionError(
                        "Corrupcao nao detetada: "
                        + resultado.falhasIntegridade());
            }

            if (!resultado.registos().isEmpty()) {
                throw new AssertionError(
                        "Foram aceites registos corrompidos");
            }

            String eventos = Files.readString(
                    prova.resolve("eventos-lider.txt"));

            if (!eventos.contains(";INTEGRIDADE;" + falha)) {
                throw new AssertionError(
                        "Evento INTEGRIDADE nao registado");
            }

            System.out.printf(
                    "11F: %s rejeitada; INTEGRIDADE confirmado; "
                    + "LSN %d-%d nao aceites%n",
                    replica, de, ate);

        } finally {
            if (processo != null && processo.isAlive()) {
                processo.destroy();

                if (!processo.waitFor(3, TimeUnit.SECONDS)) {
                    processo.destroyForcibly();
                    processo.waitFor();
                }
            }
        }
    }

    private static String java() {
        return Path.of(System.getProperty("java.home"),
                "bin", "java").toString();
    }

    private static String classpath() {
        String sep = java.io.File.pathSeparator;

        return Arrays.stream(System.getProperty("java.class.path")
                        .split(java.util.regex.Pattern.quote(sep)))
                .map(p -> Path.of(p).toAbsolutePath()
                        .normalize().toString())
                .collect(Collectors.joining(sep));
    }
}