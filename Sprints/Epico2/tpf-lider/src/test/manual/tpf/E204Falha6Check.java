package tpf;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;

public final class E204Falha6Check {
    public static void main(String[] args) throws Exception {
        boolean falha = Boolean.getBoolean("tpf.falha6");

        byte[] chave = new byte[32];
        new SecureRandom().nextBytes(chave);

        ChunkCrypto crypto = new ChunkCrypto(chave);

        byte[] texto = "Teste de nonce E2-04"
                .getBytes(StandardCharsets.UTF_8);

        Sealed primeiro = crypto.sealChunk(texto);
        Sealed segundo = crypto.sealChunk(texto);

        byte[] zeros = new byte[12];

        if (primeiro.nonce().length != 12 ||
                segundo.nonce().length != 12) {
            throw new AssertionError("Tamanho do nonce invalido");
        }

        if (!Arrays.equals(texto, crypto.open(primeiro)) ||
                !Arrays.equals(texto, crypto.open(segundo))) {
            throw new AssertionError("Leitura autenticada falhou");
        }

        if (Arrays.equals(primeiro.salt(), segundo.salt())) {
            throw new AssertionError("Salt repetido");
        }

        if (falha) {
            if (!Arrays.equals(primeiro.nonce(), zeros) ||
                    !Arrays.equals(segundo.nonce(), zeros)) {
                throw new AssertionError("Nonce fixo nao reproduzido");
            }

            System.out.println(
                    "FALHA 6: dois nonces de 12 bytes a zero");
            System.out.println(
                    "FALHA 6: salts diferentes; leitura autenticada OK");

        } else {
            if (Arrays.equals(primeiro.nonce(), zeros) ||
                    Arrays.equals(segundo.nonce(), zeros) ||
                    Arrays.equals(primeiro.nonce(), segundo.nonce())) {
                throw new AssertionError(
                        "Nonces aleatorios nao confirmados");
            }

            System.out.println(
                    "NORMAL: dois nonces aleatorios diferentes");
            System.out.println(
                    "NORMAL: leitura autenticada OK");
        }

        System.out.println("FALHA 6 CHECK OK");
    }
}