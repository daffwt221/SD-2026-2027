package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class E204Ensaio11b {
    private static final long QUOTA = 8_000_000;
    private static final Duration PRAZO = Duration.ofSeconds(25);

    public static void main(String[] args) throws Exception {
        System.setProperty("tpf.reconciliacao", "400");
        System.setProperty("tpf.manifesto", "800");
        System.setProperty("tpf.esperaManifesto", "6000");
        System.setProperty("tpf.ack.timeout.ms", "1200");
        System.setProperty("tpf.periodo.hb.ms", "150");
        System.setProperty("tpf.suspeita.ms", "900");
        System.setProperty("tpf.morta.ms", "1800");
        Path raiz = Files.createTempDirectory("tpf-e204-check-");
        Path pasta = Files.createDirectory(raiz.resolve("lider"));
        Map<String, Process> replicas = new HashMap<>();
        Map<String, Path> pastas = new HashMap<>();

        try {
            testarManutencao(pasta, raiz, replicas, pastas);
            System.out.println("ENSAIO 11B OK");
        } finally {
            fecharReplicas(replicas);
        }
    }

    private static void testarManutencao(Path pasta, Path raiz,
            Map<String, Process> replicas, Map<String, Path> pastas) throws Exception {

        Path log = pasta.resolve("registos.log");
        Path catalogo = pasta.resolve("catalogo.txt");
        RegistoLocal registos = new RegistoLocal(log);

        try (SeladorChunks selador = new SeladorChunks(
                log, pasta.resolve("selados"), pasta.resolve("master.key"));
             ChunkDispatcher lider = new ChunkDispatcher(pasta, 0)) {

            lider.prepararManutencao();
            lider.iniciar();
            lider.configurarSelador(selador);
            lider.iniciarManutencao();
            selador.iniciar();

            for (String id : List.of("A", "B", "C", "D")) {
                pastas.put(id, Files.createDirectory(raiz.resolve(id)));
                replicas.put(id, iniciarReplica(
                        id, lider, pastas.get(id), lider.gerarToken()));
            }

            esperar(() -> lider.estado().lines()
                    .filter(s -> s.contains("VIVA")).count() == 4,
                    "quatro replicas vivas");

            // Reproduzir /rajada 400 50.
            for (int i = 1; i <= 400; i++) {
                long lsn = registos.acrescentar(
                        "teste", "arquivo",
                        "RAJADA " + i + "/400 " + "x".repeat(220));

                exigir(lsn == i, "LSN esperado " + i);
                selador.verificarAposRegisto();

                if (i < 400) Thread.sleep(50);
            }

            selador.selarPendentesAgora();

            esperar(() -> {
                if (!Files.isRegularFile(catalogo)) return false;

                List<String> linhas = Files.readAllLines(catalogo);
                if (linhas.isEmpty()) return false;

                long ultimo = linhas.stream()
                        .mapToLong(l -> Long.parseLong(l.split(";", -1)[2]))
                        .max().orElse(0);

                if (ultimo != 400) return false;

                for (String linha : linhas) {
                    String[] c = linha.split(";", -1);
                    if (c.length < 6 || !c[5].equals("DURAVEL"))
                        return false;

                    if (copias(pasta, c[0]).size() != 3)
                        return false;

                    for (String id : copias(pasta, c[0])) {
                        if (!Files.isRegularFile(
                                pastas.get(id).resolve("dados-" + id)
                                        .resolve(c[0] + ".bin")))
                            return false;
                    }
                }
                return true;
            }, "400 registos duraveis e R=3");

            exigir(Files.readAllLines(log).size() == 400,
                    "400 registos preservados");

            System.out.printf(java.util.Locale.ROOT,
                    "11B: alfa=%.0f registos=400 chunks=%d R=3%n",
                    Wire.ALFA, Files.readAllLines(catalogo).size());

            System.out.println("11B: evidencias em " + raiz);
        }
    }

    private static long quotaReplica(String id) {
        return switch (id) {
            case "A" -> 8_000_000L;
            case "B" -> 2_000_000L;
            case "C" -> 4_000_000L;
            case "D" -> 6_000_000L;
            default -> throw new IllegalArgumentException(id);
        };
    }
    private static Path testarRecuperacaoTotal(Path antiga, Path raiz, Map<String, Process> replicas,
                                                Map<String, Path> pastas) throws Exception {
        Path nova = Files.createDirectory(raiz.resolve("lider-recuperado"));
        Files.copy(antiga.resolve("master.key"), nova.resolve("master.key"));
        Files.copy(antiga.resolve("replicas.txt"), nova.resolve("replicas.txt"));
        try (ChunkDispatcher lider = new ChunkDispatcher(nova, 0)) {
            lider.prepararManutencao();
            lider.iniciarHub();
            // Tal como no bot, a recuperação começa antes de as réplicas se voltarem a ligar.
            var religar = java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    Thread.sleep(700);
                    for (String id : pastas.keySet()) replicas.put(id, iniciarReplica(id, lider, pastas.get(id), null));
                } catch (IOException | InterruptedException e) {
                    throw new java.util.concurrent.CompletionException(e);
                }
            });
            exigir(lider.recuperarTudo() == 5, "último LSN recuperado");
            religar.get();
            RegistoLocal registos = new RegistoLocal(nova.resolve("registos.log"));
            exigir(registos.acrescentar("teste", "arquivo", "Depois da falha") == 6, "retoma no LSN 6");
            exigir(Files.readString(nova.resolve("eventos-lider.txt")).contains(";RECUPERADO;"), "evento recuperado");
        }
        return nova;
    }

    private static void auditar(Path antiga, Path nova, Map<String, Path> replicas) throws Exception {
        List<String> comando = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-cp", classpathAbsoluto(), "tpf.ArquivoCheck", nova.toString()));
        for (String id : replicas.keySet().stream().sorted().toList()) {
            comando.add(replicas.get(id).resolve("dados-" + id).toString());
        }
        comando.addAll(List.of("--referencia", antiga.toString()));
        Process analise = new ProcessBuilder(comando).redirectErrorStream(true).start();
        String relatorio = new String(analise.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        exigir(analise.waitFor() == 0 && relatorio.contains("perdidos (0)")
                        && relatorio.contains("de texto em claro: 0"),
                "auditoria de recuperação:\n" + relatorio);
        System.out.println(relatorio);
    }

    private static Process iniciarReplica(String id, ChunkDispatcher lider, Path pasta, String token) throws IOException {
        List<String> comando = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dtpf.periodo.hb.ms=150", "-Dtpf.backoff.min.ms=100", "-Dtpf.backoff.max.ms=400",
                "-cp", classpathAbsoluto(), "tpf.ReplicaService", id,
                "ws://127.0.0.1:" + lider.porto(), Long.toString(quotaReplica(id))));
        if (token != null) comando.add(token);
        return new ProcessBuilder(comando).directory(pasta.toFile()).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(pasta.resolve("replica-console.txt").toFile())).start();
    }

    private static String classpathAbsoluto() {
        String separador = java.io.File.pathSeparator;
        return java.util.Arrays.stream(System.getProperty("java.class.path").split(
                        java.util.regex.Pattern.quote(separador), -1))
                .map(entrada -> Path.of(entrada).toAbsolutePath().normalize().toString())
                .collect(java.util.stream.Collectors.joining(separador));
    }

    private static String liderEsperarChunk(Path pasta, Set<String> esperadas) throws Exception {
        Path catalogo = pasta.resolve("catalogo.txt");
        esperar(() -> Files.isRegularFile(catalogo) && !Files.readAllLines(catalogo).isEmpty(), "chunk no catálogo");
        String id = Files.readAllLines(catalogo).get(0).split(";", 2)[0];
        esperar(() -> copias(pasta, id).equals(esperadas), "cópias " + esperadas);
        return id;
    }

    private static Set<String> copias(Path pasta, String id) throws IOException {
        return Files.readAllLines(pasta.resolve("catalogo.txt")).stream().filter(l -> l.startsWith(id + ";"))
                .map(l -> l.split(";", -1)[4]).filter(s -> !s.isEmpty()).findFirst()
                .map(s -> Set.of(s.split(","))).orElse(Set.of());
    }

    private static void fecharReplicas(Map<String, Process> replicas) throws InterruptedException {
        for (Process p : replicas.values()) parar(p);
        replicas.clear();
    }

    private static void parar(Process p) throws InterruptedException {
        if (p == null) return;
        p.destroy();
        if (!p.waitFor(3, java.util.concurrent.TimeUnit.SECONDS)) {
            p.destroyForcibly();
            p.waitFor();
        }
    }

    @FunctionalInterface
    private interface Condicao { boolean satisfeita() throws Exception; }

    private static void esperar(Condicao condicao, String detalhe) throws Exception {
        long fim = System.nanoTime() + PRAZO.toNanos();
        while (System.nanoTime() < fim) {
            if (condicao.satisfeita()) return;
            Thread.sleep(35);
        }
        throw new AssertionError("Tempo esgotado: " + detalhe);
    }

    private static void exigir(boolean condicao, String detalhe) {
        if (!condicao) throw new AssertionError(detalhe);
    }
}
