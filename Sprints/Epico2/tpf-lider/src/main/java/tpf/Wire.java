package tpf;

import java.util.Base64;
import java.util.List;

/** Parâmetros do líder e mensagens do protocolo de replicação. */
public final class Wire {
    public static final int CHUNK_MAX_BYTES = inteiro("tpf.chunk.max.bytes", 65_536);
    public static final int PAD_BYTES = inteiro("tpf.pad.bytes", 4_096);
    public static final long SELAGEM_MS = longo("tpf.selagem.ms", 5_000);
    public static final int PORTO = Integer.getInteger("tpf.porto", 8765);
    public static final long PERIODO_HB_MS = longo("tpf.periodo.hb.ms", 2_000);
    public static final long SUSPEITA_MS = longo("tpf.suspeita.ms", 6_000);
    public static final long MORTA_MS = longo("tpf.morta.ms", 10_000);
    public static final long TOKEN_VALIDADE_MS = longo("tpf.token.validade.ms", 600_000);
    public static final int R = inteiro("tpf.r", 3);
    public static final int W_MIN = inteiro("tpf.w.min", 2);
    public static final long ACK_TIMEOUT_MS = longo("tpf.ack.timeout.ms", 4_000);
    public static final int MAX_RONDAS = inteiro("tpf.max.rondas", 3);
    public static final long MARGEM_BYTES = Long.getLong("tpf.margem.bytes", 65_536);
    public static final double ALFA = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS = longo("tpf.backoff.min.ms", 1_000);
    public static final long BACKOFF_MAX_MS = longo("tpf.backoff.max.ms", 30_000);
    public static final long RECONCILIACAO_MS = longo("tpf.reconciliacao", 5_000);
    public static final long MANIFESTO_MS = longo("tpf.manifesto", 30_000);
    public static final long ESPERA_MANIFESTO_MS = longo("tpf.esperaManifesto", 10_000);
    public static final int REPARACOES_POR_RONDA = inteiro("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = inteiro("tpf.desafios", 8);
    public static final int DESAFIO_BYTES = inteiro("tpf.desafioBytes", 1_024);
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CONTROLO = "tpf-ctl";

    private static volatile int fatorReplicacao = R;

    static {
        if (PORTO < 0 || PORTO > 65_535 || SUSPEITA_MS >= MORTA_MS || W_MIN > R
                || MARGEM_BYTES < 0 || !Double.isFinite(ALFA) || ALFA < 0
                || BACKOFF_MIN_MS > BACKOFF_MAX_MS) {
            throw new IllegalArgumentException("Parâmetros E2-03 inválidos");
        }
    }

    private Wire() { }

    public static int quorum() {
        return Math.max(W_MIN, fatorReplicacao / 2 + 1);
    }

    static int fatorReplicacao() {
        return fatorReplicacao;
    }

    static void definirFatorReplicacao(int novoR) {
        if (novoR < W_MIN || novoR > 16_777_216)
            throw new IllegalArgumentException("R tem de estar entre " + W_MIN + " e 16777216");
        fatorReplicacao = novoR;
    }

    static String topicoReplica(String id) {
        return "tpf-r-" + id;
    }

    static boolean idReplicaValido(String id) {
        return id.matches("[A-Za-z0-9_-]{1,100}");
    }

    static boolean idChunkValido(String id) {
        return id.matches("[0-9a-f]{64}");
    }

    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }

        public static Fetch decode(String mensagem) {
            String[] c = campos(mensagem, "FETCH", 3);
            return new Fetch(pedidoValido(c[1]), chunkValido(c[2]));
        }
    }

    // O .hdr original é opcional no protocolo e necessário para reenviar um STORE de reparação.
    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       byte[] salt, byte[] nonce, byte[] dados, byte[] header) {
        public Data(String replica, String pedido, String chunkId, int versaoChave,
                    byte[] salt, byte[] nonce, byte[] dados) {
            this(replica, pedido, chunkId, versaoChave, salt, nonce, dados, null);
        }

        public String encode() {
            String mensagem = "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave
                    + ";" + base64(salt) + ";" + base64(nonce) + ";" + base64(dados);
            return header == null ? mensagem : mensagem + ";" + base64(header);
        }

        public static Data decode(String mensagem) {
            String[] c = campos(mensagem, "DATA", 8, 9);
            return new Data(replicaValida(c[1]), pedidoValido(c[2]), chunkValido(c[3]),
                    Integer.parseInt(c[4]), bytes(c[5]), bytes(c[6]), bytes(c[7]),
                    c.length == 9 ? bytes(c[8]) : null);
        }
    }

    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }

        public static Delete decode(String mensagem) {
            return new Delete(chunkValido(campos(mensagem, "DELETE", 2)[1]));
        }
    }

    // Só a resposta inclui o pedido. A identidade da réplica vem da sessão autenticada no hub.
    public record Manifesto(long versao, String chunkId, int versaoChave,
                            byte[] salt, byte[] nonce, byte[] dados, String pedido) {
        public Manifesto(long versao, String chunkId, int versaoChave, byte[] salt, byte[] nonce, byte[] dados) {
            this(versao, chunkId, versaoChave, salt, nonce, dados, null);
        }

        public String encode() {
            String mensagem = "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave
                    + ";" + base64(salt) + ";" + base64(nonce) + ";" + base64(dados);
            return pedido == null ? mensagem : mensagem + ";" + pedido;
        }

        public static Manifesto decode(String mensagem) {
            String[] c = campos(mensagem, "MANIFESTO", 7, 8);
            long versao = Long.parseLong(c[1]);
            if (versao < 1) throw new IllegalArgumentException("Versão de manifesto inválida");
            return new Manifesto(versao, chunkValido(c[2]), Integer.parseInt(c[3]),
                    bytes(c[4]), bytes(c[5]), bytes(c[6]), c.length == 8 ? pedidoValido(c[7]) : null);
        }
    }

    public record PedidoManifesto(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }

        public static PedidoManifesto decode(String mensagem) {
            return new PedidoManifesto(pedidoValido(campos(mensagem, "MANIFESTO?", 2)[1]));
        }
    }

    public record PedidoInventario(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }

        public static PedidoInventario decode(String mensagem) {
            return new PedidoInventario(pedidoValido(campos(mensagem, "INVENTARIO?", 2)[1]));
        }
    }

    public record Inventario(String replica, String pedido, List<String> chunkIds) {
        public Inventario {
            chunkIds = List.copyOf(chunkIds);
        }

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }

        public static Inventario decode(String mensagem) {
            String[] c = campos(mensagem, "INVENTARIO", 5);
            List<String> ids = c[4].isEmpty() ? List.of() : List.of(c[4].split(",", -1));
            if (Integer.parseInt(c[3]) != ids.size()) throw new IllegalArgumentException("Contagem do inventário inválida");
            ids.forEach(Wire::chunkValido);
            return new Inventario(replicaValida(c[1]), pedidoValido(c[2]), ids);
        }
    }

    public record PedidoPosse(String pedido, String chunkId, int inicio, int comprimento, byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + base64(nonce);
        }

        public static PedidoPosse decode(String mensagem) {
            String[] c = campos(mensagem, "POSSE?", 6);
            int inicio = Integer.parseInt(c[3]);
            int comprimento = Integer.parseInt(c[4]);
            byte[] nonce = bytes(c[5]);
            if (inicio < 0 || comprimento < 1 || nonce.length == 0)
                throw new IllegalArgumentException("Intervalo ou nonce do desafio inválido");
            return new PedidoPosse(pedidoValido(c[1]), chunkValido(c[2]), inicio, comprimento, nonce);
        }
    }

    public record Posse(String replica, String pedido, byte[] hash) {
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + base64(hash); }

        public static Posse decode(String mensagem) {
            String[] c = campos(mensagem, "POSSE", 4);
            byte[] hash = bytes(c[3]);
            if (hash.length != 32) throw new IllegalArgumentException("Hash da prova inválido");
            return new Posse(replicaValida(c[1]), pedidoValido(c[2]), hash);
        }
    }

    private static String[] campos(String mensagem, String tipo, int numero) {
        return campos(mensagem, tipo, numero, numero);
    }

    private static String[] campos(String mensagem, String tipo, int minimo, int maximo) {
        String[] campos = mensagem.split(";", -1);
        if (!tipo.equals(campos[0]) || campos.length < minimo || campos.length > maximo)
            throw new IllegalArgumentException(tipo + " inválido");
        return campos;
    }

    private static String replicaValida(String replica) {
        if (!idReplicaValido(replica)) throw new IllegalArgumentException("Identificador de réplica inválido");
        return replica;
    }

    private static String pedidoValido(String pedido) {
        if (!pedido.matches("[A-Za-z0-9_-]{1,100}")) throw new IllegalArgumentException("Pedido inválido");
        return pedido;
    }

    private static String chunkValido(String chunkId) {
        if (!idChunkValido(chunkId)) throw new IllegalArgumentException("Identificador de chunk inválido");
        return chunkId;
    }

    private static byte[] bytes(String texto) { return Base64.getDecoder().decode(texto); }
    private static String base64(byte[] dados) { return Base64.getEncoder().encodeToString(dados); }

    private static int inteiro(String nome, int padrao) {
        int n = Integer.getInteger(nome, padrao);
        if (n < 1 || n > 16_777_216) throw new IllegalArgumentException(nome + " inválido");
        return n;
    }

    private static long longo(String nome, long padrao) {
        long n = Long.getLong(nome, padrao);
        if (n < 1 || n > 86_400_000) throw new IllegalArgumentException(nome + " inválido");
        return n;
    }
}
