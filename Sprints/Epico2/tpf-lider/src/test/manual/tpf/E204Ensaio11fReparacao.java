package tpf;

import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public final class E204Ensaio11fReparacao {
    private static final List<String> IDS = List.of("A", "B", "C", "D");

    public static void main(String[] args) throws Exception {
        if (args.length != 1)
            throw new IllegalArgumentException("Uso: <raiz11f>");

        System.setProperty("tpf.reconciliacao", "150");
        System.setProperty("tpf.manifesto", "800");
        System.setProperty("tpf.ack.timeout.ms", "1200");
        System.setProperty("tpf.periodo.hb.ms", "150");
        System.setProperty("tpf.suspeita.ms", "900");
        System.setProperty("tpf.morta.ms", "1800");

        Path raiz = Path.of(args[0]);
        Path cenario = raiz.resolve("cenario-corrupcao");
        Path recuperado = cenario.resolve("lider-recuperado");
        Path prova = cenario.resolve("reparacao-lider");

        if (Files.exists(prova))
            throw new IllegalStateException(
                    "A prova de reparacao ja existe");

        Path catalogoOriginal = recuperado.resolve("catalogo.txt");

        List<String> chunks = Files.readAllLines(catalogoOriginal)
                .stream()
                .filter(s -> s.matches("^[0-9a-f]{64};.*"))
                .map(s -> s.split(";", -1)[0])
                .toList();

        if (chunks.size() != 10)
            throw new AssertionError("Esperados 10 chunks");

        // Confirmar que o cenario continua adulterado.
        if (hash(cenario.resolve(
                "B/dados-B/" + chunks.get(0) + ".bin"))
                .equals(chunks.get(0)))
            throw new AssertionError("B ja nao esta corrompida");

        if (hash(cenario.resolve(
                "C/dados-C/" + chunks.get(1) + ".bin"))
                .equals(chunks.get(1)))
            throw new AssertionError("C ja nao esta corrompida");

        int faltasD = 0;
        for (String id : chunks)
            if (Files.notExists(cenario.resolve(
                    "D/dados-D/" + id + ".bin")))
                faltasD++;

        if (faltasD != 3)
            throw new AssertionError(
                    "Esperadas tres ausencias em D: " + faltasD);

        Files.createDirectory(prova);

        for (String nome : List.of(
                "master.key", "replicas.txt",
                "catalogo.txt", "registos.log")) {
            Files.copy(recuperado.resolve(nome), prova.resolve(nome));
        }

        Path selados = Files.createDirectory(prova.resolve("selados"));

        for (String id : chunks) {
            for (String ext : List.of(".bin", ".hdr")) {
                Files.copy(recuperado.resolve(
                        "selados/" + id + ext),
                        selados.resolve(id + ext));
            }
        }

        Map<String, Process> processos = new TreeMap<>();

        System.out.println("11F: reparacao a partir de B/C corrompidas "
                + "e tres chunks ausentes em D");

        try (ChunkDispatcher lider = new ChunkDispatcher(prova, 0)) {
            lider.prepararManutencao();
            lider.configurarR(4);
            lider.iniciar();

            for (String id : IDS) {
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
                        prova.resolve("console-" + id + ".txt").toFile()))
                    .start();

                processos.put(id, processo);
            }

            long inicio = System.nanoTime();
            long limite = inicio + TimeUnit.SECONDS.toNanos(120);

            while (lider.estado().lines()
                    .filter(s -> s.contains("VIVA")).count() < 4) {
                if (System.nanoTime() >= limite)
                    throw new AssertionError("Timeout a ligar replicas");
                Thread.sleep(100);
            }

            lider.iniciarManutencao();

            boolean reparado = false;

            while (System.nanoTime() < limite) {
                if (quarentaCopiasValidas(cenario, prova, chunks)) {
                    String eventos = Files.readString(
                            prova.resolve("eventos-lider.txt"));

                    long reparacoes = eventos.lines()
                            .filter(s -> s.contains(";REPARACAO;"))
                            .count();

                    if (reparacoes >= 2) {
                        reparado = true;
                        break;
                    }
                }

                Thread.sleep(300);
            }

            Path eventosPath = prova.resolve("eventos-lider.txt");
            String eventos = Files.readString(eventosPath);

            long reparacoes = eventos.lines()
                    .filter(s -> s.contains(";REPARACAO;"))
                    .count();

            long possesFalhadas = eventos.lines()
                    .filter(s -> s.contains(";POSSE_FALHOU;"))
                    .count();

            long copiasAusentes = eventos.lines()
                    .filter(s -> s.contains(";COPIA_AUSENTE;"))
                    .count();

            System.out.printf(
                    "11F: REPARACAO=%d POSSE_FALHOU=%d "
                    + "COPIA_AUSENTE=%d%n",
                    reparacoes, possesFalhadas, copiasAusentes);

            if (!reparado)
                throw new AssertionError(
                        "R=4 nao foi reposto integralmente; "
                        + "consultar eventos em " + eventosPath);

            System.out.printf(
                    "11F REPARACAO OK: 40/40 copias validas; "
                    + "R=4; %.2f segundos%n",
                    (System.nanoTime() - inicio) / 1e9);

            System.out.println("11F: evidencias em " + prova);

        } finally {
            for (Process p : processos.values()) {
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

    private static boolean quarentaCopiasValidas(
            Path cenario, Path prova, List<String> chunks)
            throws Exception {

        Path catalogo = prova.resolve("catalogo.txt");
        if (!Files.isRegularFile(catalogo)) return false;

        List<String> linhas = Files.readAllLines(catalogo).stream()
                .filter(s -> s.matches("^[0-9a-f]{64};.*"))
                .toList();

        if (linhas.size() != 10) return false;

        for (String linha : linhas) {
            String[] c = linha.split(";", -1);

            if (c.length < 6
                    || !"DURAVEL".equals(c[5])
                    || !Set.of(c[4].split(","))
                        .equals(Set.copyOf(IDS)))
                return false;
        }

        for (String id : chunks) {
            for (String replica : IDS) {
                Path dados = cenario.resolve(replica)
                        .resolve("dados-" + replica);

                Path bin = dados.resolve(id + ".bin");
                Path hdr = dados.resolve(id + ".hdr");

                if (!Files.isRegularFile(bin)
                        || !Files.isRegularFile(hdr))
                    return false;

                if (!hash(bin).equals(id))
                    return false;
            }
        }

        return true;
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