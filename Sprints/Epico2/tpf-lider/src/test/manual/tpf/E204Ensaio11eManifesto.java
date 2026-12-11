package tpf;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

public final class E204Ensaio11eManifesto {
    private static final Duration PRAZO = Duration.ofSeconds(35);
    private static final long QUOTA = 8_000_000L;

    public static void main(String[] args) throws Exception {
        System.setProperty("tpf.esperaManifesto", "6000");

        Path raiz = Files.createTempDirectory("tpf-ensaio-11e-");
        Path antigo = raiz.resolve("lider");
        Path novo = raiz.resolve("lider-recuperado");

        int porto;
        try (ServerSocket socket = new ServerSocket(0)) {
            porto = socket.getLocalPort();
        }

        Map<String, Process> replicas = new TreeMap<>();
        Process processoLider = null;

        System.out.println("11E: evidencias em " + raiz);

        try {
            processoLider = arrancarLider(raiz, porto);

            esperar(() -> Files.isRegularFile(
                    raiz.resolve("pronto.flag")), "lider pronto");

            for (String id : List.of("A", "B", "C")) {
                Path pasta = Files.createDirectory(raiz.resolve(id));
                String token = Files.readString(
                        raiz.resolve("token-" + id + ".txt")).trim();

                replicas.put(id, arrancarReplica(
                        id, porto, pasta, token));
            }

            esperar(() -> {
                Path ficheiro = antigo.resolve("replicas.txt");
                return Files.isRegularFile(ficheiro)
                        && Files.readAllLines(ficheiro).size() == 3;
            }, "tres replicas autenticadas");

            Files.writeString(raiz.resolve("iniciar.flag"), "INICIAR");
            Path manifestoA = raiz.resolve("A/dados-A/manifesto.bin");
            Path manifestoAntigo = raiz.resolve("manifesto-antigo-A.bin");
            System.out.println("11E: rajada iniciada");

            Path progresso = raiz.resolve("progresso.txt");
            Path catalogo = antigo.resolve("catalogo.txt");

            // Guardar a primeira versao duravel de A.
            esperar(() -> Files.isRegularFile(manifestoA)
                    && ultimoDuravel(catalogo) > 0,
                    "primeiro manifesto duravel");

            Files.copy(manifestoA, manifestoAntigo);

            long versaoAntiga = versaoManifesto(manifestoAntigo);
            System.out.println("11E MANIFESTO: guardada v" + versaoAntiga);

            esperar(() -> {
                if (!Files.isRegularFile(progresso)
                        || !Files.isRegularFile(catalogo)) return false;

                long lsn = lerProgresso(progresso);
                long duravel = ultimoDuravel(catalogo);

                return lsn >= 135 && lsn < 180
                        && duravel >= 1 && duravel < lsn;
            }, "registos duraveis e pendentes durante a rajada");

            long lsnAntes = lerProgresso(progresso);

            // Falha abrupta: nao executa close() nem shutdown hooks Java.
            processoLider.destroyForcibly();

            if (!processoLider.waitFor(10, TimeUnit.SECONDS)) {
                throw new AssertionError(
                        "O processo do lider nao terminou");
            }

            if (processoLider.isAlive()) {
                throw new AssertionError("Lider ainda ativo");
            }

            if (Files.exists(raiz.resolve("concluido.flag"))) {
                throw new AssertionError(
                        "A rajada terminou antes da falha");
            }

            long lsnCriado = Files.readAllLines(
                    antigo.resolve("registos.log")).size();

            long duravelAte = ultimoDuravel(catalogo);

            if (duravelAte < 1 || duravelAte >= lsnCriado) {
                throw new AssertionError(
                        "Nao existem registos pendentes para avaliar");
            }

            Path manifestoB = raiz.resolve("B/dados-B/manifesto.bin");
            Path manifestoC = raiz.resolve("C/dados-C/manifesto.bin");

            long versaoRecente = Math.max(
                    versaoManifesto(manifestoB),
                    versaoManifesto(manifestoC));

            if (versaoAntiga >= versaoRecente) {
                throw new AssertionError(
                        "Manifesto guardado nao e anterior: v"
                        + versaoAntiga + " >= v" + versaoRecente);
            }

            Files.copy(manifestoAntigo, manifestoA,
                    StandardCopyOption.REPLACE_EXISTING);

            System.out.printf(
                    "11E MANIFESTO: A=v%d B/C mais recente=v%d%n",
                    versaoAntiga, versaoRecente);

            System.out.printf(
                    "11E: LIDER MORTO progresso=%d "
                    + "LSN criados=%d ultimo duravel=%d%n",
                    lsnAntes, lsnCriado, duravelAte);

            // Recuperacao com exclusivamente os dois ficheiros.
            Files.createDirectory(novo);

            Files.copy(antigo.resolve("master.key"),
                    novo.resolve("master.key"),
                    StandardCopyOption.COPY_ATTRIBUTES);

            Files.copy(antigo.resolve("replicas.txt"),
                    novo.resolve("replicas.txt"),
                    StandardCopyOption.COPY_ATTRIBUTES);

            if (Files.list(novo).count() != 2) {
                throw new AssertionError(
                        "A pasta recuperada deve ter apenas dois ficheiros");
            }

            System.out.println(
                    "11E: novo lider inicializado apenas com "
                    + "master.key e replicas.txt");

            long recuperado;

            try (ChunkDispatcher lider = new ChunkDispatcher(novo, porto)) {
                lider.prepararManutencao();
                lider.iniciarHub();

                // As replicas originais continuam a correr e religam.
                recuperado = lider.recuperarTudo();
            }

            String eventosRecuperacao = Files.readString(
                    novo.resolve("eventos-lider.txt"));

            if (!eventosRecuperacao.contains(
                    ";MANIFESTO-RECUPERADO;" + versaoRecente)) {
                throw new AssertionError(
                        "A recuperacao nao selecionou o manifesto v"
                        + versaoRecente);
            }

            System.out.println(
                    "11E MANIFESTO: versao antiga ignorada; "
                    + "recuperada v" + versaoRecente);

            if (recuperado < duravelAte) {
                throw new AssertionError(
                        "Registos duraveis perdidos: esperado ate "
                        + duravelAte + ", recuperado ate " + recuperado);
            }

            List<String> recuperados = Files.readAllLines(
                    novo.resolve("registos.log"));

            if (recuperados.size() != recuperado) {
                throw new AssertionError(
                        "Quantidade de registos recuperados incoerente");
            }

            for (int i = 0; i < recuperados.size(); i++) {
                long lsn = Long.parseLong(
                        recuperados.get(i).split(";", 2)[0]);

                if (lsn != i + 1L) {
                    throw new AssertionError(
                            "LSN fora de sequencia: " + lsn);
                }
            }

            long perdidos = lsnCriado - recuperado;

            if (perdidos < 1) {
                throw new AssertionError(
                        "O ensaio nao demonstrou perda de registos pendentes");
            }

            System.out.printf(
                    "11E: RECUPERACAO OK "
                    + "criados=%d duraveis=%d recuperados=%d "
                    + "nao recuperados=%d%n",
                    lsnCriado, duravelAte, recuperado, perdidos);

            System.out.println(
                    "ENSAIO 11E - FALHA REAL DO PROCESSO VALIDADA");
            System.out.println("11E: evidencias em " + raiz);

        } finally {
            if (processoLider != null && processoLider.isAlive()) {
                processoLider.destroyForcibly();
                processoLider.waitFor();
            }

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

    private static Process arrancarLider(
            Path raiz, int porto) throws IOException {

        List<String> comando = new ArrayList<>();
        comando.add(java());
        comando.addAll(List.of(
                "-Dtpf.reconciliacao=400",
                "-Dtpf.manifesto=800",
                "-Dtpf.esperaManifesto=6000",
                "-Dtpf.ack.timeout.ms=1200",
                "-Dtpf.periodo.hb.ms=150",
                "-Dtpf.suspeita.ms=900",
                "-Dtpf.morta.ms=1800",
                "-cp", classpath(),
                "tpf.E204LiderProcesso",
                raiz.toString(), Integer.toString(porto)));

        return new ProcessBuilder(comando)
                .directory(raiz.toFile())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(
                        raiz.resolve("lider-console.txt").toFile()))
                .start();
    }

    private static Process arrancarReplica(
            String id, int porto, Path pasta, String token)
            throws IOException {

        return new ProcessBuilder(
                java(),
                "-Dtpf.periodo.hb.ms=150",
                "-Dtpf.backoff.min.ms=100",
                "-Dtpf.backoff.max.ms=400",
                "-cp", classpath(),
                "tpf.ReplicaService",
                id,
                "ws://127.0.0.1:" + porto,
                Long.toString(QUOTA),
                token)
                .directory(pasta.toFile())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(
                        pasta.resolve("replica-console.txt").toFile()))
                .start();
    }

    private static String java() {
        return Path.of(System.getProperty("java.home"),
                "bin", "java").toString();
    }

    private static String classpath() {
        String separador = java.io.File.pathSeparator;

        return Arrays.stream(System.getProperty("java.class.path")
                        .split(java.util.regex.Pattern.quote(separador)))
                .map(p -> Path.of(p).toAbsolutePath()
                        .normalize().toString())
                .collect(Collectors.joining(separador));
    }

    private static long versaoManifesto(Path ficheiro)
            throws IOException {
        String[] campos = Files.readString(ficheiro).split(";", -1);
        if (campos.length < 2 || !"MANIFESTO".equals(campos[0])) {
            throw new IOException("Manifesto invalido: " + ficheiro);
        }
        return Long.parseLong(campos[1]);
    }

    private static long lerProgresso(Path ficheiro) {
        try {
            return Long.parseLong(Files.readString(ficheiro).trim());
        } catch (Exception e) {
            return 0;
        }
    }

    private static long ultimoDuravel(Path catalogo)
            throws IOException {

        if (!Files.isRegularFile(catalogo)) return 0;

        long maior = 0;

        for (String linha : Files.readAllLines(catalogo)) {
            String[] c = linha.split(";", -1);

            if (c.length > 5 && "DURAVEL".equals(c[5])) {
                maior = Math.max(maior, Long.parseLong(c[2]));
            }
        }

        return maior;
    }

    private static void esperar(
            Condicao condicao, String descricao) throws Exception {

        long limite = System.nanoTime() + PRAZO.toNanos();

        while (System.nanoTime() < limite) {
            try {
                if (condicao.verificar()) return;
            } catch (IOException ignored) {
                // Um ficheiro pode estar a ser atualizado.
            }

            Thread.sleep(35);
        }

        throw new AssertionError("Timeout: " + descricao);
    }

    @FunctionalInterface
    private interface Condicao {
        boolean verificar() throws Exception;
    }
}