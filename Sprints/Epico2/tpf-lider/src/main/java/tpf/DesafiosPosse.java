package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

final class DesafiosPosse {
    record Desafio(String chunkId, int inicio, int comprimento, String nonce, String esperado) {
        String linha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + nonce + ";" + esperado;
        }
    }

    private final Path ficheiro;
    private final Path usados;
    private final SecureRandom aleatorio = new SecureRandom();

    DesafiosPosse(Path pasta) {
        ficheiro = pasta.resolve("desafios.txt");
        usados = pasta.resolve("desafios-usados.txt");
    }

    synchronized void preparar(String chunk, byte[] cifra) throws IOException {
        List<String> linhas = ler(ficheiro);
        List<String> consumidos = ler(usados);
        for (String linha : linhas) {
            if (!linha.startsWith(chunk + ";")) continue;
            String[] campos = linha.split(";", -1);
            if (campos.length == 5 && !consumidos.contains(campos[3])) return;
        }
        int comprimento = Math.min(Wire.DESAFIO_BYTES, cifra.length);
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = aleatorio.nextInt(cifra.length - comprimento + 1);
            byte[] nonce = new byte[32];
            aleatorio.nextBytes(nonce);
            MessageDigest digest = sha256();
            digest.update(nonce);
            digest.update(cifra, inicio, comprimento);
            var b64 = Base64.getEncoder();
            linhas.add(new Desafio(chunk, inicio, comprimento, b64.encodeToString(nonce),
                    b64.encodeToString(digest.digest())).linha());
        }
        gravar(ficheiro, linhas);
    }

    synchronized Desafio retirar(String chunk) throws IOException {
        List<String> retirados = ler(usados);
        List<Desafio> disponiveis = new ArrayList<>();
        for (String linha : ler(ficheiro)) {
            if (!linha.startsWith(chunk + ";")) continue;
            String[] campos = linha.split(";", -1);
            if (campos.length != 5 || retirados.contains(campos[3])) continue;
            disponiveis.add(new Desafio(chunk, Integer.parseInt(campos[1]), Integer.parseInt(campos[2]),
                    campos[3], campos[4]));
        }
        if (disponiveis.isEmpty()) return null;
        Desafio desafio = disponiveis.get(aleatorio.nextInt(disponiveis.size()));
        retirados.add(desafio.nonce());
        gravar(usados, retirados);
        return desafio;
    }

    private static void gravar(Path ficheiro, List<String> linhas) throws IOException {
        EscritaAtomica.gravar(ficheiro, String.join("\n", linhas) + "\n");
    }

    private static List<String> ler(Path ficheiro) throws IOException {
        return Files.isRegularFile(ficheiro) ? new ArrayList<>(Files.readAllLines(ficheiro)) : new ArrayList<>();
    }

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
