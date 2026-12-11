package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Ensaio offline de ArquivoCheck com uma captura anterior à perda do líder. */
public final class ArquivoCheckTest {
    private static final String C1 = "1".repeat(64);
    private static final String C2 = "2".repeat(64);
    private static final String C3 = "3".repeat(64);
    private static final String C4 = "4".repeat(64);
    private static final String T = "2026-10-01T10:00:";

    public static void main(String[] args) throws Exception {
        Path raiz = Files.createTempDirectory("arquivo-check-");
        try {
            verificarRelatorio(raiz);
            System.out.println("ArquivoCheckTest OK");
        } finally {
            try (var caminhos = Files.walk(raiz)) {
                for (Path caminho : caminhos.sorted(Comparator.reverseOrder()).toList())
                    Files.delete(caminho);
            }
        }
    }

    private static void verificarRelatorio(Path raiz) throws Exception {
        Path lider = Files.createDirectory(raiz.resolve("lider"));
        Path referencia = Files.createDirectory(raiz.resolve("referencia"));
        Path a = Files.createDirectory(raiz.resolve("dados-A"));
        Path b = Files.createDirectory(raiz.resolve("dados-B"));
        Path c = Files.createDirectory(raiz.resolve("dados-C"));
        Path falhas = raiz.resolve("falhas.txt");

        String texto = "O segredo é coração azul";
        Files.writeString(lider.resolve("registos.log"), registo(1, texto));
        Files.writeString(referencia.resolve("registos.log"), registo(1, texto) + registo(2, "falta durável")
                + registo(3, "falta selado") + registo(4, "falta aberto"));
        Files.writeString(lider.resolve("catalogo.txt"), linhaCatalogo(C1, 1, "A,B")
                + linhaCatalogo(C2, 2, "A,B") + linhaCatalogo(C3, 5, "B,C"));
        Files.writeString(referencia.resolve("eventos-lider.txt"),
                evento("00", "SELADO", "chunkId=" + C1 + ";lsnDe=1;lsnAte=1;tamanho=10")
                + evento("01", "COPIA_CONFIRMADA", C1 + ";A")
                + evento("02", "ACK", C2 + " A")
                + evento("03", "SELADO", "chunkId=" + C2 + ";lsnDe=2;lsnAte=2;tamanho=10")
                + evento("04", "DURAVEL", C2)
                + evento("05", "SELADO", "chunkId=" + C4 + ";lsnDe=3;lsnAte=3;tamanho=10")
                + evento("07", "ACK", C3 + " A")
                + evento("08", "COPIA_AUSENTE", C3 + ";A"));
        Files.writeString(lider.resolve("eventos-lider.txt"),
                evento("09", "CONFIG_R", "2")
                + evento("09", "QUOTA", "A;20")
                + evento("09", "QUOTA", "B;24")
                + evento("12", "ESTADO", "A SUSPEITA -> MORTA")
                + evento("13", "REPARACAO", C1 + ";selados;C")
                + evento("14", "ACK", C1 + " B")
                + evento("15", "REPARACAO", C2 + ";B;C")
                + evento("16", "ACK", C1 + " C")
                + evento("17", "REPARACAO", C3 + ";B;A")
                + evento("18", "ACK", C3 + " A")
                + evento("19", "INTEGRIDADE", C2 + ";A")
                + evento("20", "POSSE_FALHOU", C3 + ";B"));
        Files.writeString(lider.resolve("quotas.txt"), "B;12\nC;20\n");
        Files.writeString(falhas, "A;" + T + "10Z\n");

        chunk(a, C1);
        chunk(b, C1);
        chunk(c, C1);
        chunk(b, C2);
        chunk(b, C3);
        chunk(c, C3);
        Files.write(a.resolve(C2 + ".bin"), new byte[10]); // Cópia sem cabeçalho, mas ocupa quota.
        Files.write(c.resolve("manifesto.bin"), new byte[30]); // Fora da quota dos chunks.
        Files.write(c.resolve("leak.bin"), new byte[] {(byte) 0xff, '\n'});
        Files.writeString(c.resolve("leak.bin"), "coração a", java.nio.file.StandardOpenOption.APPEND);

        String relatorio = executar(lider, a, b, c, falhas, "--referencia", referencia);
        contem(relatorio, "Nunca selados (1): [4]");
        contem(relatorio, "Selados sem DURAVEL (1): [3]");
        contem(relatorio, "Duráveis perdidos (1): [2]");
        contem(relatorio, C1 + " disco=[A, B, C] catálogo=[A, B]");
        contem(relatorio, C2 + " disco=[B] catálogo=[A, B]");
        contem(relatorio, "< R: 1 | = R: 1 | > R: 1");
        contem(relatorio, "A: 20 / 20 bytes (100.00%)");
        contem(relatorio, "B: 30 / 12 bytes (250.00%) [QUOTA EXCEDIDA]");
        contem(relatorio, "C: 20 / 20 bytes (100.00%)");
        contem(relatorio, "Desvio-padrão: 70.71 pontos percentuais");
        contem(relatorio, "MORTA: " + T + "12Z");
        contem(relatorio, "Primeira REPARACAO: " + T + "13Z");
        contem(relatorio, "Último ACK correspondente: " + T + "16Z");
        contem(relatorio, "Chunks reparados: 1");
        contem(relatorio, "Ocorrências de texto em claro: 1 (ficheiros)");
        contem(relatorio, "C/leak.bin");
        contem(relatorio, "A: INTEGRIDADE=1 POSSE_FALHOU=0");
        contem(relatorio, "B: INTEGRIDADE=0 POSSE_FALHOU=1");

        Files.writeString(c.resolve("leak.bin"), "coração "); // Oito caracteres não bastam.
        String semReferencia = executar(lider, a, b, c, "--r", 2);
        contem(semReferencia, "Referência indisponível");
        contem(semReferencia, "Ocorrências de texto em claro: 0 (ficheiros)");
    }

    private static String executar(Object... argumentos) throws Exception {
        List<String> comando = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dstdout.encoding=UTF-8", "-Dsun.stdout.encoding=UTF-8", "-cp", System.getProperty("java.class.path"), "tpf.ArquivoCheck"));
        for (Object argumento : argumentos) comando.add(argumento.toString());
        Process processo = new ProcessBuilder(comando).redirectErrorStream(true).start();
        String saida = new String(processo.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (processo.waitFor() != 0) throw new AssertionError(saida);
        return saida;
    }

    private static void contem(String relatorio, String esperado) {
        if (!relatorio.contains(esperado)) throw new AssertionError("Esperava " + esperado + "\n" + relatorio);
    }

    private static String registo(long lsn, String texto) {
        return new Registo(lsn, Instant.parse(T + "00Z"), "autor", "canal", texto).serializar();
    }

    private static String linhaCatalogo(String id, long lsn, String replicas) {
        return id + ";" + lsn + ";" + lsn + ";10;" + replicas + ";DURAVEL\n";
    }

    private static String evento(String segundo, String tipo, String detalhe) {
        return T + segundo + "Z;" + tipo + ";" + detalhe + "\n";
    }

    private static void chunk(Path replica, String id) throws IOException {
        Files.write(replica.resolve(id + ".bin"), new byte[10]);
        Files.writeString(replica.resolve(id + ".hdr"), "cabecalho");
    }
}
