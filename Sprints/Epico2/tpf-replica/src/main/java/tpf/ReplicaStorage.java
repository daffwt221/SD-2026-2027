package tpf;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public final class ReplicaStorage {
    public enum Resultado { GUARDADO, JA_EXISTIA, QUOTA }

    record ChunkLido(byte[] header, byte[] cifra) { }

    private final Path pasta;
    private final Path manifesto;
    private final long quota;
    private final Map<String, Long> tamanhos = new HashMap<>();
    private long usados;

    public ReplicaStorage(Path pasta, long quota) throws IOException {
        if (quota < 0) throw new IllegalArgumentException("Quota negativa");
        this.pasta = pasta;
        this.manifesto = pasta.resolve("manifesto.bin");
        this.quota = quota;
        Files.createDirectories(pasta);
        medirOcupacao();
    }

    public synchronized Resultado store(String id, String hdr64, String bin64) throws IOException {
        validarId(id);
        byte[] header = Base64.getDecoder().decode(hdr64);
        byte[] cifra = Base64.getDecoder().decode(bin64);
        Path bin = pasta.resolve(id + ".bin");
        Path hdr = pasta.resolve(id + ".hdr");
        long tamanhoAnterior = tamanhos.getOrDefault(id, 0L);
        long semChunk = usados - tamanhoAnterior;
        if (cifra.length > tamanhoAnterior && (semChunk > quota || cifra.length > quota - semChunk))
            return Resultado.QUOTA;
        if (!id.equals(HexFormat.of().formatHex(sha256().digest(cifra))))
            throw new IOException("Hash do chunk inválido");
        validarHeader(header);

        boolean cifraIgual = conteudoIgual(bin, cifra);
        boolean headerIgual = conteudoIgual(hdr, header);
        if (!cifraIgual) {
            // Uma reparação pode repor bytes adulterados de um chunk com o mesmo id.
            gravarAtomico(bin, cifra);
        }
        tamanhos.put(id, (long) cifra.length);
        usados = semChunk + cifra.length;
        // Um reinício entre os movimentos pode deixar só .bin. O reenvio completa o par.
        if (!headerIgual) gravarAtomico(hdr, header);
        return cifraIgual && headerIgual ? Resultado.JA_EXISTIA : Resultado.GUARDADO;
    }

    public synchronized long bytesUsed() { return usados; }

    public synchronized List<String> inventario() throws IOException {
        medirOcupacao();
        return tamanhos.keySet().stream()
                .filter(id -> Files.isRegularFile(pasta.resolve(id + ".hdr")))
                .sorted().toList();
    }

    synchronized ChunkLido fetch(String id) throws IOException {
        validarId(id);
        try {
            byte[] header = Files.readAllBytes(pasta.resolve(id + ".hdr"));
            byte[] cifra = Files.readAllBytes(pasta.resolve(id + ".bin"));
            return new ChunkLido(header, cifra);
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    synchronized boolean delete(String id) throws IOException {
        validarId(id);
        boolean removeuBin = Files.deleteIfExists(pasta.resolve(id + ".bin"));
        Long tamanho = tamanhos.remove(id);
        if (tamanho != null) usados -= tamanho;
        boolean removeuHdr = Files.deleteIfExists(pasta.resolve(id + ".hdr"));
        return removeuBin || removeuHdr;
    }

    synchronized boolean guardarManifesto(String mensagem) throws IOException {
        String[] campos = mensagem.split(";", -1);
        long versao = lerVersaoManifesto(mensagem);
        if (campos.length != 7 || versao < 1) throw new IOException("Manifesto inválido");
        if (versao <= versaoManifesto()) return false;
        validarId(campos[2]);
        Base64.Decoder b64 = Base64.getDecoder();
        if (Integer.parseInt(campos[3]) < 1 || b64.decode(campos[4]).length != 32
                || b64.decode(campos[5]).length != 12 || b64.decode(campos[6]).length < 16)
            throw new IOException("Metadados de manifesto inválidos");
        gravarAtomico(manifesto, mensagem.getBytes(StandardCharsets.US_ASCII));
        return true;
    }

    synchronized String manifesto() throws IOException {
        try {
            return Files.readString(manifesto, StandardCharsets.US_ASCII);
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    synchronized long versaoManifesto() throws IOException {
        try (var entrada = Files.newInputStream(manifesto)) {
            // O prefixo e um long de versão cabem nos primeiros 32 bytes.
            return lerVersaoManifesto(new String(entrada.readNBytes(32), StandardCharsets.US_ASCII));
        } catch (NoSuchFileException e) {
            return 0;
        }
    }

    synchronized byte[] provar(String id, int inicio, int comprimento, byte[] nonce) throws IOException {
        validarId(id);
        if (inicio < 0 || comprimento < 1 || nonce.length == 0) return null;
        try (var canal = FileChannel.open(pasta.resolve(id + ".bin"), StandardOpenOption.READ)) {
            if ((long) inicio + comprimento > canal.size()) return null;
            canal.position(inicio);
            MessageDigest hash = sha256();
            hash.update(nonce);
            ByteBuffer dados = ByteBuffer.allocate(Math.min(comprimento, 8_192));
            int restante = comprimento;
            while (restante > 0) {
                dados.clear();
                dados.limit(Math.min(restante, dados.capacity()));
                int lidos = canal.read(dados);
                if (lidos < 1) return null;
                restante -= lidos;
                dados.flip();
                hash.update(dados);
            }
            return hash.digest();
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    private void medirOcupacao() throws IOException {
        Map<String, Long> medidos = new HashMap<>();
        long soma = 0;
        try (var ficheiros = Files.newDirectoryStream(pasta, "*.bin")) {
            for (Path bin : ficheiros) {
                String nome = bin.getFileName().toString();
                if (!nome.matches("[0-9a-f]{64}\\.bin") || !Files.isRegularFile(bin)) continue;
                try {
                    long tamanho = Files.size(bin);
                    medidos.put(nome.substring(0, 64), tamanho);
                    soma = Math.addExact(soma, tamanho);
                } catch (NoSuchFileException e) {
                    // Um ficheiro pode ser retirado do disco durante a leitura do inventário.
                }
            }
        }
        tamanhos.clear();
        tamanhos.putAll(medidos);
        usados = soma;
    }

    private static boolean conteudoIgual(Path ficheiro, byte[] esperado) throws IOException {
        try {
            return Files.size(ficheiro) == esperado.length
                    && MessageDigest.isEqual(Files.readAllBytes(ficheiro), esperado);
        } catch (NoSuchFileException e) {
            return false;
        }
    }

    private static void validarId(String id) throws IOException {
        if (!id.matches("[0-9a-f]{64}")) throw new IOException("Identificador de chunk inválido");
    }

    private static long lerVersaoManifesto(String mensagem) {
        String[] campos = mensagem.split(";", 3);
        if (campos.length < 3 || !campos[0].equals("MANIFESTO")) return 0;
        try {
            return Math.max(0, Long.parseLong(campos[1]));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    static Properties metadados(byte[] header) throws IOException {
        Properties props = new Properties();
        props.load(new ByteArrayInputStream(header));
        return props;
    }

    private static void validarHeader(byte[] header) throws IOException {
        if (header.length > 4_096) throw new IOException("Cabeçalho demasiado grande");
        Properties props = metadados(header);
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

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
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
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }
}
