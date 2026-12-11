package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.Arrays;

/** Cria manifestos cifrados e guarda a última versão emitida ou recuperada. */
public final class Manifesto {
    private static final byte[] FORMATO = "TPF-MANIFESTO-1".getBytes(StandardCharsets.US_ASCII);

    private final Path chave;
    private final Path ficheiroVersao;
    private long versao;

    public Manifesto(Path pasta) throws IOException {
        chave = pasta.resolve("master.key");
        ficheiroVersao = pasta.resolve("manifesto-versao.txt");
        if (Files.exists(ficheiroVersao)) {
            try {
                versao = Long.parseLong(Files.readString(ficheiroVersao).strip());
                if (versao < 0) throw new NumberFormatException("Versão negativa");
            } catch (NumberFormatException e) {
                throw new IOException("Versão de manifesto inválida em " + ficheiroVersao, e);
            }
        }
    }

    public synchronized String criar(byte[] catalogoSerializado) throws IOException, GeneralSecurityException {
        long proxima = Math.addExact(versao, 1);
        byte[] conteudo = ByteBuffer.allocate(FORMATO.length + Long.BYTES + catalogoSerializado.length)
                .put(FORMATO).putLong(proxima).put(catalogoSerializado).array();
        Sealed selado = ChunkCrypto.fromFile(chave).seal(conteudo);
        restaurarVersao(proxima);
        return new Wire.Manifesto(proxima, selado.chunkId(), selado.keyVersion(),
                selado.salt(), selado.nonce(), selado.ciphertext()).encode();
    }

    public synchronized long versao() {
        return versao;
    }

    public synchronized void restaurarVersao(long recuperada) throws IOException {
        if (recuperada <= versao) return;
        EscritaAtomica.gravar(ficheiroVersao, recuperada + "\n");
        versao = recuperada;
    }

    static Catalog abrir(Wire.Manifesto mensagem, ChunkCrypto crypto) throws GeneralSecurityException {
        byte[] conteudo = crypto.open(new Sealed(mensagem.chunkId(), mensagem.versaoChave(),
                mensagem.salt(), mensagem.nonce(), mensagem.dados()));
        if (conteudo.length < FORMATO.length + Long.BYTES)
            throw new GeneralSecurityException("Manifesto truncado");
        ByteBuffer dados = ByteBuffer.wrap(conteudo);
        byte[] formato = new byte[FORMATO.length];
        dados.get(formato);
        if (!Arrays.equals(formato, FORMATO) || dados.getLong() != mensagem.versao())
            throw new GeneralSecurityException("Formato ou versão autenticada do manifesto inválida");
        byte[] catalogo = new byte[dados.remaining()];
        dados.get(catalogo);
        return Catalog.lerManifesto(catalogo);
    }
}
