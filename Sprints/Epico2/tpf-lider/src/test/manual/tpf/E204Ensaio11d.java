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

public final class E204Ensaio11d {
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
            fecharReplicas(replicas);
            Path recuperada = testarRecuperacaoTotal(pasta, raiz, replicas, pastas);
            fecharReplicas(replicas);
            auditar(pasta, recuperada, pastas);
            testarReplicaE(raiz);
            System.out.println("E204 CHECK OK — dados e eventos em " + raiz);
        } finally {
            fecharReplicas(replicas);
        }
    }

    private static void testarReplicaE(Path raiz) throws Exception {
        Path ensaio = Files.createDirectory(raiz.resolve("ensaio-11d"));
        Path pasta = Files.createDirectory(ensaio.resolve("lider"));
        Map<String, Process> replicas = new HashMap<>();

        try {
            Path log = pasta.resolve("registos.log");
            RegistoLocal registos = new RegistoLocal(log);

            try (SeladorChunks selador = new SeladorChunks(
                        log, pasta.resolve("selados"), pasta.resolve("master.key"));
                 ChunkDispatcher lider = new ChunkDispatcher(pasta, 0)) {

                lider.prepararManutencao();
                lider.iniciar();
                lider.configurarSelador(selador);
                lider.iniciarManutencao();
                lider.configurarR(3);

                for (String id : List.of("A", "B", "C", "D", "E")) {
                    Path pastaReplica = Files.createDirectory(ensaio.resolve(id));
                    replicas.put(id, iniciarReplica(
                            id, lider, pastaReplica, lider.gerarToken()));
                }

                esperar(() -> lider.estado().lines()
                        .filter(s -> s.contains("VIVA")).count() == 5,
                        "cinco replicas vivas");

                long inicio = System.nanoTime();

                for (int lote = 0; lote < 10; lote++) {
                    for (int i = 0; i < 20; i++) {
                        int numero = lote * 20 + i + 1;
                        registos.acrescentar(
                                "teste", "arquivo", "Ensaio 11d registo " + numero);
                    }
                    exigir(selador.selarPendentesAgora() == 1,
                            "selagem do lote " + lote);
                }

                Path catalogo = pasta.resolve("catalogo.txt");

                esperar(() -> {
                    if (!Files.isRegularFile(catalogo)) return false;
                    List<String> linhas = Files.readAllLines(catalogo);
                    return linhas.size() == 10 && linhas.stream().allMatch(l -> {
                        String[] c = l.split(";", -1);
                        return c.length > 4
                                && !c[4].isEmpty()
                                && c[4].split(",").length == 3;
                    });
                }, "dez chunks com tres copias");

                List<String> linhas = Files.readAllLines(catalogo);
                long chunksE = linhas.stream()
                        .filter(l -> List.of(l.split(";", -1)[4].split(","))
                                .contains("E"))
                        .count();

                double percentagem = 100.0 * chunksE / linhas.size();
                double segundos = (System.nanoTime() - inicio) / 1e9;

                System.out.printf(
                        "ENSAIO 11D OK: 200 registos, %d chunks, E=%d (%.2f%%), %.2f segundos%n",
                        linhas.size(), chunksE, percentagem, segundos);
            }
        } finally {
            fecharReplicas(replicas);
        }
    }
    private static void testarManutencao(Path pasta, Path raiz, Map<String, Process> replicas,
                                         Map<String, Path> pastas) throws Exception {
        Path log = pasta.resolve("registos.log");
        Path selados = pasta.resolve("selados");
        RegistoLocal registos = new RegistoLocal(log);
        try (SeladorChunks selador = new SeladorChunks(log, selados, pasta.resolve("master.key"));
             ChunkDispatcher lider = new ChunkDispatcher(pasta, 0)) {
            lider.prepararManutencao();
            lider.iniciar();
            lider.configurarSelador(selador);
            lider.iniciarManutencao();
            for (String id : List.of("A", "B", "C")) {
                pastas.put(id, Files.createDirectory(raiz.resolve(id)));
                replicas.put(id, iniciarReplica(id, lider, pastas.get(id), lider.gerarToken()));
            }
            esperar(() -> lider.estado().lines().filter(s -> s.contains("VIVA")).count() == 3, "três réplicas vivas");
            for (int i = 1; i <= 5; i++) registos.acrescentar("teste", "arquivo", "Registo recuperável " + i);
            exigir(selador.selarPendentesAgora() == 1, "um chunk");
            String id = liderEsperarChunk(pasta, Set.of("A", "B", "C"));
            for (String r : List.of("A", "B", "C")) {
                Path manifesto = pastas.get(r).resolve("dados-" + r).resolve("manifesto.bin");
                esperar(() -> Files.isRegularFile(manifesto), "manifesto de " + r);
            }

            Files.delete(selados.resolve(id + ".hdr"));
            Files.delete(selados.resolve(id + ".bin"));
            pastas.put("D", Files.createDirectory(raiz.resolve("D")));
            replicas.put("D", iniciarReplica("D", lider, pastas.get("D"), lider.gerarToken()));
            esperar(() -> lider.estado().contains("D · VIVA"), "D viva");
            parar(replicas.remove("A"));
            Path eventos = pasta.resolve("eventos-lider.txt");
            esperar(() -> Files.readString(eventos).contains("REPARACAO;" + id + ";"), "reparação via FETCH");
            esperar(() -> copias(pasta, id).containsAll(Set.of("B", "C", "D")), "cópia reparada em D");
            var resultado = lider.recuperar(2, 4);
            exigir(resultado.registos().stream().map(Registo::lsn).toList().equals(List.of(2L, 3L, 4L)),
                    "intervalo recuperado ordenado sem dados locais");

            replicas.put("A", iniciarReplica("A", lider, pastas.get("A"), null));
            esperar(() -> lider.estado().contains("A · VIVA"), "regresso de A");
            esperar(() -> copias(pasta, id).size() == 3, "três cópias após regresso");
            long inicioR2 = System.nanoTime();
            lider.configurarR(2);
            esperar(() -> copias(pasta, id).size() == 2, "convergência para R=2");
            System.out.printf(java.util.Locale.ROOT, "11D CONVERGENCIA R2: %.3f s%n", (System.nanoTime() - inicioR2) / 1e9);
            long inicioR3a = System.nanoTime();
            lider.configurarR(3);
            esperar(() -> copias(pasta, id).size() == 3, "convergência para R=3");
            System.out.printf(java.util.Locale.ROOT, "11D CONVERGENCIA R3a: %.3f s%n", (System.nanoTime() - inicioR3a) / 1e9);
            long inicioR4 = System.nanoTime();
            lider.configurarR(4);
            esperar(() -> copias(pasta, id).size() == 4, "convergência para R=4");
            System.out.printf(java.util.Locale.ROOT, "11D CONVERGENCIA R4: %.3f s%n", (System.nanoTime() - inicioR4) / 1e9);
            long inicioR3b = System.nanoTime();
            lider.configurarR(3);
            esperar(() -> copias(pasta, id).size() == 3, "regresso para R=3");
            System.out.printf(java.util.Locale.ROOT, "11D CONVERGENCIA R3b: %.3f s%n", (System.nanoTime() - inicioR3b) / 1e9);
            System.out.println("R4 CHECK OK");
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
                "ws://127.0.0.1:" + lider.porto(), Long.toString("E".equals(id) ? 10_000_000L : QUOTA)));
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
