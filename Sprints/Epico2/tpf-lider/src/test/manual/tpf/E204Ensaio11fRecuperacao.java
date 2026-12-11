package tpf;

import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public final class E204Ensaio11fRecuperacao {

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("Uso: <raiz11f>");
        }

        System.setProperty("tpf.esperaManifesto", "6000");
        System.setProperty("tpf.ack.timeout.ms", "1200");
        System.setProperty("tpf.periodo.hb.ms", "150");
        System.setProperty("tpf.suspeita.ms", "900");
        System.setProperty("tpf.morta.ms", "1800");

        Path raiz = Path.of(args[0]);
        Path cenario = raiz.resolve("cenario-corrupcao");
        Path antigo = raiz.resolve("lider");
        Path novo = cenario.resolve("lider-recuperado");

        if (!Files.isDirectory(cenario) || Files.exists(novo)) {
            throw new IllegalStateException(
                    "Cenario inexistente ou recuperacao ja iniciada");
        }

        List<String> ids = Files.readAllLines(
                antigo.resolve("catalogo.txt")).stream()
                .filter(s -> s.matches("^[0-9a-f]{64};.*"))
                .map(s -> s.split(";", -1)[0])
                .toList();

        if (ids.size() != 10) {
            throw new AssertionError("Esperados 10 chunks originais");
        }

        Path binB = cenario.resolve(
                "B/dados-B/" + ids.get(0) + ".bin");

        Path binC = cenario.resolve(
                "C/dados-C/" + ids.get(1) + ".bin");

        if (hash(binB).equals(ids.get(0))
                || hash(binC).equals(ids.get(1))) {
            throw new AssertionError(
                    "A corrupcao de B ou C nao esta presente");
        }

        // Confirmar as tres eliminacoes em D.
        int ausentesD = 0;
        for (String id : ids) {
            Path bin = cenario.resolve("D/dados-D/" + id + ".bin");
            Path hdr = cenario.resolve("D/dados-D/" + id + ".hdr");

            if (Files.notExists(bin) && Files.notExists(hdr)) {
                ausentesD++;
            }
        }

        if (ausentesD != 3) {
            throw new AssertionError(
                    "Esperadas tres copias eliminadas em D");
        }

        Files.createDirectory(novo);

        Files.copy(antigo.resolve("master.key"),
                novo.resolve("master.key"));

        Files.copy(antigo.resolve("replicas.txt"),
                novo.resolve("replicas.txt"));

        Map<String, Process> replicas = new TreeMap<>();

        try (ChunkDispatcher lider = new ChunkDispatcher(novo, 0)) {
            lider.prepararManutencao();
            lider.configurarR(4);
            lider.iniciarHub();

            for (String id : List.of("A", "B", "C", "D")) {
                Path dir = cenario.resolve(id);

                Process processo = new ProcessBuilder(
                        java(),
                        "-Dtpf.periodo.hb.ms=150",
                        "-Dtpf.backoff.min.ms=100",
                        "-Dtpf.backoff.max.ms=400",
                        "-cp", classpath(),
                        "tpf.ReplicaService",
                        id,
                        "ws://127.0.0.1:" + lider.porto(),
                        "8000000")
                    .directory(dir.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(
                        dir.resolve("recuperacao-console.txt").toFile()))
                    .start();

                replicas.put(id, processo);
            }

            try {
                long limite = System.nanoTime()
                        + TimeUnit.SECONDS.toNanos(30);

                while (lider.estado().lines()
                        .filter(s -> s.contains("VIVA")).count() != 4) {

                    if (System.nanoTime() >= limite) {
                        throw new AssertionError(
                                "Timeout a aguardar quatro replicas");
                    }

                    Thread.sleep(100);
                }

                System.out.println(
                        "11F: quatro replicas adulteradas ligadas");

                long recuperado = lider.recuperarTudo();

                if (recuperado != 200) {
                    throw new AssertionError(
                            "Recuperados " + recuperado
                            + " LSN; esperados 200");
                }

                Path logNovo = novo.resolve("registos.log");
                Path logOriginal = antigo.resolve("registos.log");

                if (Files.mismatch(logNovo, logOriginal) != -1) {
                    throw new AssertionError(
                            "O log recuperado difere do original");
                }

                int chunksRecuperados = 0;

                for (String id : ids) {
                    Path bin = novo.resolve("selados/" + id + ".bin");
                    Path hdr = novo.resolve("selados/" + id + ".hdr");

                    if (!Files.isRegularFile(bin)
                            || !Files.isRegularFile(hdr)
                            || !hash(bin).equals(id)) {
                        throw new AssertionError(
                                "Chunk recuperado invalido: " + id);
                    }

                    chunksRecuperados++;
                }

                String eventos = Files.readString(
                        novo.resolve("eventos-lider.txt"));

                long integridade = eventos.lines()
                        .filter(s -> s.contains(";INTEGRIDADE;"))
                        .count();

                System.out.println(
                        "11F RECUPERACAO OK: 200/200 LSN");
                System.out.println(
                        "11F: log recuperado identico ao original");
                System.out.println(
                        "11F: chunks validos = " + chunksRecuperados);
                System.out.println(
                        "11F: eventos INTEGRIDADE = " + integridade);
                System.out.println(
                        "11F: copias eliminadas inicialmente em D = "
                        + ausentesD);
                System.out.println(
                        "11F: evidencias em " + novo);
            } finally {
                for (Process p : replicas.values()) {
                    if (p.isAlive()) {
                        p.destroy();

                        if (!p.waitFor(3, TimeUnit.SECONDS)) {
                            p.destroyForcibly();
                            p.waitFor();
                        }
                    }
                }
            }
        }
    }

    private static String hash(Path ficheiro) throws Exception {
        return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256")
                        .digest(Files.readAllBytes(ficheiro)));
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