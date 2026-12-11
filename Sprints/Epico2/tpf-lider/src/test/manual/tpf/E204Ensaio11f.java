package tpf;

import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public final class E204Ensaio11f {
    private static final long QUOTA = 8_000_000L;
    private static final Duration PRAZO = Duration.ofSeconds(35);
    private static final List<String> IDS = List.of("A", "B", "C", "D");

    public static void main(String[] args) throws Exception {
        System.setProperty("tpf.reconciliacao", "400");
        System.setProperty("tpf.manifesto", "800");
        System.setProperty("tpf.esperaManifesto", "6000");
        System.setProperty("tpf.ack.timeout.ms", "1200");
        System.setProperty("tpf.periodo.hb.ms", "150");
        System.setProperty("tpf.suspeita.ms", "900");
        System.setProperty("tpf.morta.ms", "1800");

        Path raiz = Files.createTempDirectory("tpf-ensaio-11f-");
        Path pasta = Files.createDirectory(raiz.resolve("lider"));
        Map<String, Process> replicas = new TreeMap<>();

        System.out.println("11F: evidencias em " + raiz);

        try {
            Path log = pasta.resolve("registos.log");
            RegistoLocal registos = new RegistoLocal(log);

            try (SeladorChunks selador = new SeladorChunks(
                        log, pasta.resolve("selados"),
                        pasta.resolve("master.key"));
                 ChunkDispatcher lider = new ChunkDispatcher(pasta, 0)) {

                lider.prepararManutencao();
                lider.iniciar();
                lider.configurarSelador(selador);
                lider.iniciarManutencao();
                lider.configurarR(4);

                for (String id : IDS) {
                    Path dir = Files.createDirectory(raiz.resolve(id));

                    Process processo = new ProcessBuilder(
                            java(),
                            "-Dtpf.periodo.hb.ms=150",
                            "-Dtpf.backoff.min.ms=100",
                            "-Dtpf.backoff.max.ms=400",
                            "-cp", classpath(),
                            "tpf.ReplicaService",
                            id,
                            "ws://127.0.0.1:" + lider.porto(),
                            Long.toString(QUOTA),
                            lider.gerarToken())
                        .directory(dir.toFile())
                        .redirectErrorStream(true)
                        .redirectOutput(ProcessBuilder.Redirect.appendTo(
                            dir.resolve("replica-console.txt").toFile()))
                        .start();

                    replicas.put(id, processo);
                }

                esperar(() -> lider.estado().lines()
                        .filter(s -> s.contains("VIVA")).count() == 4,
                        "quatro replicas VIVA");

                for (int lote = 0; lote < 10; lote++) {
                    for (int i = 0; i < 20; i++) {
                        int n = lote * 20 + i + 1;
                        registos.acrescentar(
                                "teste", "arquivo",
                                "ENSAIO 11F REGISTO " + n);
                    }

                    if (selador.selarPendentesAgora() != 1) {
                        throw new AssertionError(
                                "Falha na selagem do lote " + lote);
                    }
                }

                Path catalogo = pasta.resolve("catalogo.txt");

                esperar(() -> {
                    if (!Files.isRegularFile(catalogo)) return false;

                    List<String> linhas = Files.readAllLines(catalogo);
                    if (linhas.size() != 10) return false;

                    for (String linha : linhas) {
                        String[] c = linha.split(";", -1);

                        if (c.length < 6
                                || !"DURAVEL".equals(c[5])
                                || !Set.of(c[4].split(","))
                                    .equals(Set.copyOf(IDS)))
                            return false;

                        String chunk = c[0];

                        for (String id : IDS) {
                            Path dados = raiz.resolve(id)
                                    .resolve("dados-" + id);
                            Path bin = dados.resolve(chunk + ".bin");
                            Path hdr = dados.resolve(chunk + ".hdr");

                            if (!Files.isRegularFile(bin)
                                    || !Files.isRegularFile(hdr))
                                return false;

                            byte[] bytes = Files.readAllBytes(bin);
                            String hash = HexFormat.of().formatHex(
                                    MessageDigest.getInstance("SHA-256")
                                            .digest(bytes));

                            if (!hash.equals(chunk)) return false;
                        }
                    }

                    return true;
                }, "10 chunks DURAVEL em quatro replicas");

                esperar(() -> {
                    for (String id : IDS) {
                        if (!Files.isRegularFile(
                                raiz.resolve(id)
                                    .resolve("dados-" + id)
                                    .resolve("manifesto.bin")))
                            return false;
                    }
                    return true;
                }, "quatro manifestos");

                if (Files.readAllLines(log).size() != 200) {
                    throw new AssertionError(
                            "Esperados exatamente 200 registos");
                }

                System.out.println(
                        "11F BASE OK: 200 registos, "
                        + "10 chunks DURAVEL, R=4, "
                        + "40 copias SHA-256 validas");
            }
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

        System.out.println("11F: dados preservados em " + raiz);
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

    private static void esperar(Condicao condicao, String detalhe)
            throws Exception {

        long limite = System.nanoTime() + PRAZO.toNanos();

        while (System.nanoTime() < limite) {
            try {
                if (condicao.verificar()) return;
            } catch (java.io.IOException ignored) {
                // Ficheiro eventualmente em atualizacao.
            }

            Thread.sleep(35);
        }

        throw new AssertionError("Timeout: " + detalhe);
    }

    @FunctionalInterface
    private interface Condicao {
        boolean verificar() throws Exception;
    }
}