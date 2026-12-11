package tpf;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;

public final class E204Falha2Check {
    public static void main(String[] args) throws Exception {
        boolean falha = Boolean.getBoolean("tpf.falha2");

        byte[] chave = new byte[32];
        new SecureRandom().nextBytes(chave);

        ChunkCrypto crypto = new ChunkCrypto(chave);
        byte[] original = "Teste de integridade E2-04"
                .getBytes(StandardCharsets.UTF_8);

        Sealed chunk = crypto.sealChunk(original);

        String hashClaro = ChunkCrypto.sha256Hex(original);
        String hashCifra = ChunkCrypto.sha256Hex(chunk.ciphertext());

        if (!falha) {
            if (!chunk.chunkId().equals(hashCifra))
                throw new AssertionError("ID diferente do hash da cifra");

            if (!Arrays.equals(original, crypto.open(chunk)))
                throw new AssertionError("Round-trip falhou");

            System.out.println(
                    "NORMAL: ID corresponde ao hash da cifra; leitura OK");
        } else {
            if (!chunk.chunkId().equals(hashClaro)
                    || chunk.chunkId().equals(hashCifra))
                throw new AssertionError("Falha 2 nao reproduzida");

            boolean rejeitado = false;

            try {
                crypto.open(chunk);
            } catch (GeneralSecurityException esperado) {
                rejeitado = true;
                System.out.println(
                        "FALHA 2: leitura rejeitada: "
                        + esperado.getMessage());
            }

            if (!rejeitado)
                throw new AssertionError(
                        "Chunk com ID incorreto foi aceite");
        }

        System.out.println("FALHA 2 CHECK OK");
    }
}