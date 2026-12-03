package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;

/** Registo de eventos partilhado pelo líder. */
public final class EventosLider {
    private final Path path;

    public EventosLider(Path path) {
        this.path = path.toAbsolutePath().normalize();
    }

    public void escrever(String evento, String detalhe) throws IOException {
        String linha = Instant.now() + ";" + evento + ";"
                + detalhe.replace('\n', ' ').replace('\r', ' ') + "\n";
        // Há escritores distintos para o mesmo ficheiro: registo, selagem e replicação.
        synchronized (EventosLider.class) {
            Files.createDirectories(path.getParent());
            ByteBuffer bytes = StandardCharsets.UTF_8.encode(linha);
            try (FileChannel fc = FileChannel.open(path, StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND, StandardOpenOption.WRITE)) {
                while (bytes.hasRemaining()) fc.write(bytes);
                fc.force(true);
            }
        }
    }

    void registar(String evento, String detalhe) {
        try {
            escrever(evento, detalhe);
        } catch (IOException e) {
            System.err.println("Falha ao gravar evento " + evento + ": " + e.getMessage());
        }
    }
}
