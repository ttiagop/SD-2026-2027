package tpf;

public final class Wire {
    // E2-02
    public static final int CHUNK_MAX_BYTES = getInt("tpf.chunk_max_bytes", "tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES = getInt("tpf.pad_bytes", "tpf.padBytes", 4096);
    public static final long SELAGEM_MS = getLong("tpf.selagem_ms", "tpf.selagemMs", 5000L);

    // E2-03
    public static final int PORTO = getInt("tpf.porto", "tpf.port", 8765);
    public static final long PERIODO_HB_MS = getLong("tpf.periodo_hb_ms", "tpf.periodoHbMs", 2000L);
    public static final long SUSPEITA_MS = getLong("tpf.suspeita_ms", "tpf.suspeitaMs", 6000L);
    // E2-04: MORTA_MS = 30000 ms, como no Enquadramento do trabalho (Figura 4: A falha em t=20 e fica MORTA em t=50)
    public static final long MORTA_MS = getLong("tpf.morta_ms", "tpf.morta", 30000L);
    public static final long TOKEN_VALIDADE_MS = getLong("tpf.token_validade_ms", "tpf.tokenValidadeMs", 600000L);
    public static final int R = getInt("tpf.r", "tpf.R", 3);
    public static final int W_MIN = getInt("tpf.w_min", "tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS = getLong("tpf.ack_timeout_ms", "tpf.ackTimeoutMs", 4000L);
    public static final int MAX_RONDAS = getInt("tpf.max_rondas", "tpf.maxRondas", 3);
    public static final long MARGEM_BYTES = getLong("tpf.margem_bytes", "tpf.margemBytes", 65536L);
    public static final double ALFA = getDouble("tpf.alfa", "tpf.ALFA", 1.0);
    public static final long BACKOFF_MIN_MS = getLong("tpf.backoff_min_ms", "tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS = getLong("tpf.backoff_max_ms", "tpf.backoffMaxMs", 30000L);

    // E2-04: manutenção e recuperação
    public static final long RECONCILIACAO_MS = getLong("tpf.reconciliacao", "tpf.reconciliacao_ms", 5000L);
    // MANIFESTO_MS escolhido pelo grupo: 10 s (ver README, "Parâmetros")
    public static final long MANIFESTO_MS = getLong("tpf.manifesto", "tpf.manifesto_ms", 10000L);
    public static final long ESPERA_MANIFESTO_MS = getLong("tpf.esperaManifesto", "tpf.espera_manifesto_ms", 10000L);
    public static final int REPARACOES_POR_RONDA = getInt("tpf.reparacoes", "tpf.reparacoes_por_ronda", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;
    public static final int DESAFIO_BYTES = 1024;

    // Falhas injetadas (ensaio 12): -Dtpf.teste.falha=<1..6>; 0 = código correto
    public static final int FALHA = getInt("tpf.teste.falha", "tpf.falha", 0);

    // R pode mudar em execução com /config r <n>; o reconciliador converge para o novo valor
    private static volatile int rAtual = R;

    public static int r() {
        return rAtual;
    }

    public static void setR(int novoR) {
        if (novoR < 1) {
            throw new IllegalArgumentException("R deve ser >= 1");
        }
        rAtual = novoR;
    }

    public static boolean falha(int n) {
        return FALHA == n;
    }

    private Wire() { }

    public static int maioria(int r) {
        return (r / 2) + 1;
    }

    public static int acksNecessarios(int r) {
        return Math.max(W_MIN, maioria(r));
    }

    private static int getInt(String key1, String key2, int defaultValue) {
        String val = System.getProperty(key1);
        if (val == null || val.isBlank()) {
            val = System.getProperty(key2);
        }
        if (val != null && !val.isBlank()) {
            try {
                return Integer.parseInt(val.trim());
            } catch (NumberFormatException ignored) { }
        }
        return defaultValue;
    }

    private static long getLong(String key1, String key2, long defaultValue) {
        String val = System.getProperty(key1);
        if (val == null || val.isBlank()) {
            val = System.getProperty(key2);
        }
        if (val != null && !val.isBlank()) {
            try {
                return Long.parseLong(val.trim());
            } catch (NumberFormatException ignored) { }
        }
        return defaultValue;
    }

    private static double getDouble(String key1, String key2, double defaultValue) {
        String val = System.getProperty(key1);
        if (val == null || val.isBlank()) {
            val = System.getProperty(key2);
        }
        if (val != null && !val.isBlank()) {
            try {
                return Double.parseDouble(val.trim());
            } catch (NumberFormatException ignored) { }
        }
        return defaultValue;
    }
}
