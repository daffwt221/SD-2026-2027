package tpf;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public final class E204Falha3Check {
    public static void main(String[] args) throws Exception {
        System.setProperty("tpf.ack.timeout.ms", "4000");
        System.setProperty("tpf.periodo.hb.ms", "150");

        Path raiz = Files.createTempDirectory("tpf-falha3-");
        Path pasta = Files.createDirectory(raiz.resolve("lider"));
        Path replicaDir = Files.createDirectory(raiz.resolve("A"));
        Process processo = null;

        System.out.println("FALHA 3: evidencias em " + raiz);

        try (SeladorChunks selador = new SeladorChunks(
                    pasta.resolve("registos.log"),
                    pasta.resolve("selados"),
                    pasta.resolve("master.key"));
             ChunkDispatcher lider = new ChunkDispatcher(pasta, 0)) {

            lider.iniciar();

            processo = new ProcessBuilder(
                    java(),
                    "-Dtpf.falha.ackAntesDeGravar=true",
                    "-Dtpf.falha.ackPausa=15000",
                    "-Dtpf.periodo.hb.ms=150",
                    "-cp", classpath(),
                    "tpf.ReplicaService",
                    "A",
                    "ws://127.0.0.1:" + lider.porto(),
                    "8000000",
                    lider.gerarToken())
                .directory(replicaDir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(
                        replicaDir.resolve("console.txt").toFile()))
                .start();

            long limite = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(20);

            while (!lider.estado().contains("VIVA")) {
                if (System.nanoTime() >= limite)
                    throw new AssertionError(
                            "Replica nao ficou VIVA");
                Thread.sleep(100);
            }

            RegistoLocal registos =
                    new RegistoLocal(pasta.resolve("registos.log"));

            registos.acrescentar(
                    "teste", "arquivo", "FALHA 3 ACK PREMATURO");

            if (selador.selarPendentesAgora() != 1)
                throw new AssertionError("Selagem falhou");

            Path selados = pasta.resolve("selados");
            String id;

            try (var ficheiros =
                    Files.newDirectoryStream(selados, "*.bin")) {
                var iterator = ficheiros.iterator();
                if (!iterator.hasNext())
                    throw new AssertionError("Chunk nao encontrado");
                id = iterator.next().getFileName()
                        .toString().replace(".bin", "");
            }

            Path bin = replicaDir.resolve("dados-A")
                    .resolve(id + ".bin");

            Path eventosLider =
                    pasta.resolve("eventos-lider.txt");

            Path eventosReplica =
                    replicaDir.resolve("eventos-A.txt");

            limite = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(12);

            boolean ack = false;
            boolean pausa = false;

            while (System.nanoTime() < limite) {
                String el = Files.readString(eventosLider);
                String er = Files.isRegularFile(eventosReplica)
                        ? Files.readString(eventosReplica) : "";

                ack = el.contains(";ACK;" + id + " A");
                pausa = er.contains(
                        " ACK_ANTES_DE_GRAVAR " + id);

                if (ack && pausa) break;
                Thread.sleep(50);
            }

            if (!ack || !pausa)
                throw new AssertionError(
                        "ACK prematuro nao confirmado");

            if (Files.exists(bin))
                throw new AssertionError(
                        "Chunk ja estava gravado antes da interrupcao");

            System.out.println(
                    "FALHA 3: ACK recebido sem ficheiro fisico");

            processo.destroyForcibly();
            processo.waitFor(5, TimeUnit.SECONDS);

            if (processo.isAlive())
                throw new AssertionError(
                        "Nao foi possivel parar a replica");

            if (Files.exists(bin))
                throw new AssertionError(
                        "Chunk apareceu depois da interrupcao");

            System.out.println(
                    "FALHA 3: replica interrompida antes da escrita");
            System.out.println(
                    "FALHA 3 CHECK OK: ACK prematuro demonstrado");

        } finally {
            if (processo != null && processo.isAlive()) {
                processo.destroyForcibly();
                processo.waitFor();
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