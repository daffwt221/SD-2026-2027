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

public final class E204Ensaio11cCompleto {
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
            System.out.println("ENSAIO 11C - FASE 1 OK");
        } finally {
            fecharReplicas(replicas);
        }
    }

    private static void testarManutencao(Path pasta, Path raiz,
            Map<String, Process> replicas, Map<String, Path> pastas) throws Exception {

        Path log = pasta.resolve("registos.log");
        Path catalogo = pasta.resolve("catalogo.txt");
        RegistoLocal registos = new RegistoLocal(log);
        var progresso = new java.util.concurrent.atomic.AtomicInteger();

        try (SeladorChunks selador = new SeladorChunks(
                log, pasta.resolve("selados"), pasta.resolve("master.key"));
             ChunkDispatcher lider = new ChunkDispatcher(pasta, 0)) {

            lider.prepararManutencao();
            lider.iniciar();
            lider.configurarSelador(selador);
            lider.iniciarManutencao();
            selador.iniciar();

            for (String id : List.of("A", "B", "C")) {
                pastas.put(id, Files.createDirectory(raiz.resolve(id)));
                replicas.put(id, iniciarReplica(
                        id, lider, pastas.get(id), lider.gerarToken()));
            }

            esperar(() -> lider.estado().lines()
                    .filter(s -> s.contains("VIVA")).count() == 3,
                    "tres replicas iniciais");

            // Executor independente para injetar falhas durante a escrita.
            var falhas = java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    // A quarta replica fica disponivel antes da primeira falha.
                    esperar(() -> progresso.get() >= 65, "LSN 65");
                    pastas.put("D", Files.createDirectory(raiz.resolve("D")));
                    replicas.put("D", iniciarReplica(
                            "D", lider, pastas.get("D"), lider.gerarToken()));
                    esperar(() -> lider.estado().contains("D · VIVA"), "D viva");

                    String[] vitimas = {"A", "B", "C"};
                    int[] marcos = {80, 160, 240};

                    for (int indice = 0; indice < vitimas.length; indice++) {
                        String vitima = vitimas[indice];
                        int marco = marcos[indice];

                        esperar(() -> progresso.get() >= marco, "LSN " + marco);

                        // Guardar os chunks associados a esta replica.
                        Set<String> afetados = new java.util.HashSet<>();
                        for (String linha : Files.readAllLines(catalogo)) {
                            String[] campos = linha.split(";", -1);
                            if (campos.length > 4 &&
                                    List.of(campos[4].split(",")).contains(vitima)) {
                                afetados.add(campos[0]);
                            }
                        }

                        exigir(!afetados.isEmpty(),
                                "A replica " + vitima + " deve guardar chunks");

                        long inicio = System.nanoTime();
                        parar(replicas.remove(vitima));

                        esperar(() -> lider.estado().contains(vitima + " · MORTA"),
                                "morte de " + vitima);

                        long morte = System.nanoTime();

                        // Confirmar tres replicas vivas com ficheiros fisicos
                        // para cada chunk afetado pela falha.
                        esperar(() -> {
                            String estado = lider.estado();

                            for (String chunk : afetados) {
                                Set<String> atuais = copias(pasta, chunk);
                                long disponiveis = atuais.stream()
                                        .filter(id -> !id.equals(vitima))
                                        .filter(id -> estado.contains(id + " · VIVA"))
                                        .filter(id -> {
                                            Path bin = pastas.get(id)
                                                    .resolve("dados-" + id)
                                                    .resolve(chunk + ".bin");
                                            return Files.isRegularFile(bin);
                                        }).count();

                                if (disponiveis < 3) return false;
                            }
                            return true;
                        }, "R=3 apos morte de " + vitima);

                        long fim = System.nanoTime();

                        System.out.printf(java.util.Locale.ROOT,
                                "11C COMPLETO: falha=%s LSN=%d "
                                + "deteccao=%.3f s reparacao=%.3f s total=%.3f s%n",
                                vitima, progresso.get(),
                                (morte - inicio) / 1e9,
                                (fim - morte) / 1e9,
                                (fim - inicio) / 1e9);

                        replicas.put(vitima, iniciarReplica(
                                vitima, lider, pastas.get(vitima), null));

                        esperar(() -> lider.estado().contains(vitima + " · VIVA"),
                                "regresso de " + vitima);
                    }

                } catch (Exception e) {
                    throw new java.util.concurrent.CompletionException(e);
                }
            });

            // Reproduzir a escrita usada pelo comando /rajada 300 100.
            try {
                for (int i = 1; i <= 300; i++) {
                    String texto = "RAJADA " + i + "/300 "
                            + "x".repeat(220);

                    exigir(registos.acrescentar(
                            "teste", "arquivo", texto) == i, "LSN " + i);

                    selador.verificarAposRegisto();
                    progresso.set(i);

                    if (i < 300) Thread.sleep(100);
                }
            } finally {
                // Nao cancelar silenciosamente as falhas.
                falhas.get();
            }

            // Garantir que o ultimo lote pendente e selado.
            selador.selarPendentesAgora();

            esperar(() -> {
                if (!Files.isRegularFile(catalogo)) return false;

                var linhas = Files.readAllLines(catalogo);
                if (linhas.isEmpty()) return false;

                long ultimo = linhas.stream()
                        .mapToLong(l -> Long.parseLong(l.split(";", -1)[2]))
                        .max().orElse(0);

                if (ultimo != 300) return false;

                String estado = lider.estado();

                for (String linha : linhas) {
                    String[] campos = linha.split(";", -1);
                    String chunk = campos[0];

                    long disponiveis = copias(pasta, chunk).stream()
                            .filter(id -> estado.contains(id + " · VIVA"))
                            .filter(id -> Files.isRegularFile(
                                    pastas.get(id).resolve("dados-" + id)
                                            .resolve(chunk + ".bin")))
                            .count();

                    if (disponiveis < 3 || !campos[5].equals("DURAVEL"))
                        return false;
                }
                return true;
            }, "todos os chunks duraveis com R=3");

            exigir(Files.readAllLines(log).size() == 300,
                    "300 registos no log");

            System.out.println("ENSAIO 11C COMPLETO: 300 registos, "
                    + "tres falhas durante a rajada e R=3");
            System.out.println("11C: evidencias em " + raiz);
        }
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
                "ws://127.0.0.1:" + lider.porto(), Long.toString(QUOTA)));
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
