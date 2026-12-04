package tpf;

/** Parâmetros do líder, configuráveis com propriedades da JVM. */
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
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CONTROLO = "tpf-ctl";

    static {
        if (PORTO < 0 || PORTO > 65_535 || SUSPEITA_MS >= MORTA_MS || W_MIN > R
                || MARGEM_BYTES < 0 || !Double.isFinite(ALFA) || ALFA < 0
                || BACKOFF_MIN_MS > BACKOFF_MAX_MS) {
            throw new IllegalArgumentException("Parâmetros E2-03 inválidos");
        }
    }

    private Wire() { }

    public static int quorum() {
        return Math.max(W_MIN, R / 2 + 1);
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
