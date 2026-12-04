package tpf;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;

public final class ReplicaStorage {
    public enum Resultado { GUARDADO, JA_EXISTIA, QUOTA }

    private final Path pasta;
    private final long quota;
    private long usados;

    public ReplicaStorage(Path pasta, long quota) throws IOException {
        if (quota < 0) throw new IllegalArgumentException("Quota negativa");
        this.pasta = pasta;
        this.quota = quota;
        Files.createDirectories(pasta);
        try (var ficheiros = Files.newDirectoryStream(pasta, "*.bin")) {
            for (Path bin : ficheiros) usados = Math.addExact(usados, Files.size(bin));
        }
    }

    public synchronized Resultado store(String id, String hdr64, String bin64) throws IOException {
        if (!id.matches("[0-9a-f]{64}")) throw new IOException("Identificador de chunk inválido");
        byte[] header = Base64.getDecoder().decode(hdr64);
        byte[] cifra = Base64.getDecoder().decode(bin64);
        Path bin = pasta.resolve(id + ".bin");
        Path hdr = pasta.resolve(id + ".hdr");
        boolean existeBin = Files.exists(bin);
        boolean existeHdr = Files.exists(hdr);
        if (!existeBin && (usados > quota || cifra.length > quota - usados)) return Resultado.QUOTA;
        if (!id.equals(sha256(cifra))) throw new IOException("Hash do chunk inválido");
        validarHeader(header);
        if (existeBin && !MessageDigest.isEqual(Files.readAllBytes(bin), cifra))
            throw new IOException("Cifra existente não corresponde");
        if (existeHdr && !MessageDigest.isEqual(Files.readAllBytes(hdr), header))
            throw new IOException("Cabeçalho existente não corresponde");
        if (existeBin && existeHdr) return Resultado.JA_EXISTIA;

        if (!existeBin) {
            gravarAtomico(bin, cifra);
            usados += cifra.length;
        }
        // Um reinício entre os dois movimentos pode deixar só .bin. O reenvio completa o par.
        if (!existeHdr) gravarAtomico(hdr, header);
        return Resultado.GUARDADO;
    }

    public synchronized long bytesUsed() { return usados; }

    public synchronized List<String> inventario() throws IOException {
        try (var ficheiros = Files.list(pasta)) {
            return ficheiros.map(p -> p.getFileName().toString())
                    .filter(nome -> nome.matches("[0-9a-f]{64}\\.bin"))
                    .map(nome -> nome.substring(0, 64))
                    .filter(id -> Files.isRegularFile(pasta.resolve(id + ".hdr")))
                    .sorted().toList();
        }
    }

    private static void validarHeader(byte[] header) throws IOException {
        if (header.length > 4_096) throw new IOException("Cabeçalho demasiado grande");
        Properties props = new Properties();
        props.load(new ByteArrayInputStream(header));
        long de = Long.parseLong(props.getProperty("lsnDe", "-1"));
        long ate = Long.parseLong(props.getProperty("lsnAte", "-1"));
        int versao = Integer.parseInt(props.getProperty("keyVersion", "-1"));
        int original = Integer.parseInt(props.getProperty("tamanhoPlaintext", "-1"));
        Base64.Decoder b64 = Base64.getDecoder();
        if (de < 1 || ate < de || versao < 1 || original < 1
                || b64.decode(props.getProperty("salt", "")).length != 32
                || b64.decode(props.getProperty("nonce", "")).length != 12)
            throw new IOException("Metadados de chunk inválidos");
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private void gravarAtomico(Path destino, byte[] bytes) throws IOException {
        Path tmp = Files.createTempFile(pasta, ".store-", ".tmp");
        try {
            try (FileChannel fc = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) fc.write(buffer);
                fc.force(true);
            }
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }
}
