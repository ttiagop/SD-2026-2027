package tpf;

public class HeartbeatMonitor {

    public enum EstadoReplica {
        VIVA,
        SUSPEITA,
        MORTA
    }

    private final String replicaId;
    private EstadoReplica estado;
    private long quota;
    private long usados;
    private long reservados;
    private long ultimoHbMs;

    public HeartbeatMonitor(String replicaId, long usados, long quota, long agoraMs) {
        this.replicaId = replicaId;
        this.usados = usados;
        this.quota = quota;
        this.reservados = 0L;
        this.ultimoHbMs = agoraMs;
        this.estado = EstadoReplica.VIVA;
    }

    /**
     * Atualiza métricas a partir de um HB recebido e passa a réplica a VIVA.
     * Devolve o estado anterior caso tenha ocorrido transição, ou null se manteve VIVA.
     */
    public EstadoReplica onHeartbeat(long usadosReportados, long quotaReportada, long agoraMs) {
        EstadoReplica antigo = this.estado;
        this.usados = Math.max(0L, usadosReportados);
        this.quota = Math.max(0L, quotaReportada);
        this.ultimoHbMs = agoraMs;
        this.estado = EstadoReplica.VIVA;
        return (antigo != EstadoReplica.VIVA) ? antigo : null;
    }

    /**
     * Aplica SUSPEITA_MS e MORTA_MS com base no instante atual.
     * Devolve o estado anterior se houve transição, ou null caso contrário.
     */
    public EstadoReplica atualizarEstado(long agoraMs) {
        long decorrido = agoraMs - ultimoHbMs;
        EstadoReplica novo;
        if (decorrido >= Wire.MORTA_MS) {
            novo = EstadoReplica.MORTA;
        } else if (decorrido >= Wire.SUSPEITA_MS) {
            novo = EstadoReplica.SUSPEITA;
        } else {
            novo = EstadoReplica.VIVA;
        }

        if (novo != this.estado) {
            EstadoReplica antigo = this.estado;
            this.estado = novo;
            return antigo;
        }
        return null;
    }

    public long getLivreEfetivo() {
        return quota - usados - reservados;
    }

    public void reservar(long tamanho) {
        this.reservados += tamanho;
    }

    public void confirmarReserva(long tamanho) {
        long confirmado = Math.min(this.reservados, tamanho);
        this.reservados -= confirmado;
        this.usados += tamanho;
    }

    public void libertarReserva(long tamanho) {
        this.reservados = Math.max(0L, this.reservados - tamanho);
    }

    public String getReplicaId() {
        return replicaId;
    }

    public EstadoReplica getEstado() {
        return estado;
    }

    public long getQuota() {
        return quota;
    }

    public long getUsados() {
        return usados;
    }

    public long getReservados() {
        return reservados;
    }

    public long getUltimoHbMs() {
        return ultimoHbMs;
    }
}
