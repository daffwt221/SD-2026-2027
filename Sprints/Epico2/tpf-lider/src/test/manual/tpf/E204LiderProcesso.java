package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class E204LiderProcesso {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("Uso: <raiz> <porto>");
        }

        Path raiz = Path.of(args[0]);
        Path pasta = raiz.resolve("lider");
        int porto = Integer.parseInt(args[1]);

        Files.createDirectories(pasta);

        Path log = pasta.resolve("registos.log");
        Path inicio = raiz.resolve("iniciar.flag");
        Path progresso = raiz.resolve("progresso.txt");

        try (SeladorChunks selador = new SeladorChunks(
                    log, pasta.resolve("selados"),
                    pasta.resolve("master.key"));
             ChunkDispatcher lider = new ChunkDispatcher(pasta, porto)) {

            lider.prepararManutencao();
            lider.iniciar();
            lider.configurarSelador(selador);
            lider.iniciarManutencao();
            selador.iniciar();

            for (String id : new String[]{"A", "B", "C"}) {
                Files.writeString(
                    raiz.resolve("token-" + id + ".txt"),
                    lider.gerarToken()
                );
            }

            Files.writeString(raiz.resolve("pronto.flag"), "PRONTO");

            long limite = System.nanoTime()
                    + java.util.concurrent.TimeUnit.SECONDS.toNanos(60);

            while (Files.notExists(inicio)) {
                if (System.nanoTime() > limite) {
                    throw new IllegalStateException(
                        "Timeout a aguardar inicio");
                }
                Thread.sleep(100);
            }

            RegistoLocal registos = new RegistoLocal(log);

            for (int i = 1; i <= 300; i++) {
                long lsn = registos.acrescentar(
                    "teste", "arquivo",
                    "RAJADA " + i + "/300 " + "x".repeat(220)
                );

                selador.verificarAposRegisto();

                Files.writeString(
                    progresso,
                    Long.toString(lsn),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING
                );

                if (i < 300) Thread.sleep(100);
            }

            selador.selarPendentesAgora();

            Files.writeString(
                raiz.resolve("concluido.flag"), "300"
            );
        }
    }
}