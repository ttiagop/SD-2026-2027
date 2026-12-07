package tpf;

public final class Wire {
    public static final int PORTO = getInt("tpf.porto", "tpf.port", 8765);
    public static final long PERIODO_HB_MS = getLong("tpf.periodo_hb_ms", "tpf.periodoHbMs", 2000L);
    public static final long BACKOFF_MIN_MS = getLong("tpf.backoff_min_ms", "tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS = getLong("tpf.backoff_max_ms", "tpf.backoffMaxMs", 30000L);

    // E2-04: falhas injetadas (-Dtpf.teste.falha=3: ACK antes de gravar, terminando logo a seguir)
    public static final int FALHA = getInt("tpf.teste.falha", "tpf.falha", 0);

    private Wire() { }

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
}
