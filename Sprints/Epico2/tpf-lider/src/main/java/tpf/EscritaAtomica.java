package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

final class EscritaAtomica {
    private static final int MAX_TENTATIVAS = 9;
    private static final long INTERVALO_MS = 25;

    private EscritaAtomica() { }

    static void gravar(Path destino, String texto) throws IOException {
        gravar(destino, texto.getBytes(StandardCharsets.UTF_8));
    }

    static void gravar(Path destino, byte[] dados) throws IOException {
        Path pasta = destino.toAbsolutePath().getParent();
        Files.createDirectories(pasta);
        Path temporario = Files.createTempFile(pasta, "." + destino.getFileName() + "-", ".tmp");
        try {
            try (FileChannel ficheiro = FileChannel.open(temporario, StandardOpenOption.WRITE)) {
                ByteBuffer bytes = ByteBuffer.wrap(dados);
                while (bytes.hasRemaining()) ficheiro.write(bytes);
                ficheiro.force(true);
            }
            substituir(temporario, destino);
        } finally {
            Files.deleteIfExists(temporario);
        }
    }

    private static void substituir(Path temporario, Path destino) throws IOException {
        for (int tentativa = 1; ; tentativa++) {
            try {
                Files.move(temporario, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (AccessDeniedException e) {
                if (tentativa == MAX_TENTATIVAS) throw e;
                // No Windows, um leitor com o destino aberto pode bloquear a substituição.
                try {
                    Thread.sleep(INTERVALO_MS);
                } catch (InterruptedException interrompida) {
                    Thread.currentThread().interrupt();
                    e.addSuppressed(interrompida);
                    throw e;
                }
            }
        }
    }
}
