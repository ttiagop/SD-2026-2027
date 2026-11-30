package tpf;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ReplicaRegistry implements AutoCloseable {

    public record ReplicaSnapshot(
            String id,
            HeartbeatMonitor.EstadoReplica estado,
            long usados,
            long quota,
            long reservados,
            long livreEfetivo
    ) { }

    private final Map<String, HeartbeatMonitor> monitores = new LinkedHashMap<>();
    private final ArquivoLog arquivoLog;
    private final ScheduledExecutorService scheduler;

    public ReplicaRegistry(ArquivoLog arquivoLog) {
        this(arquivoLog, true);
    }

    public ReplicaRegistry(ArquivoLog arquivoLog, boolean iniciarTimer) {
        this.arquivoLog = arquivoLog;
        if (iniciarTimer) {
            this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "heartbeat-monitor");
                t.setDaemon(true);
                return t;
            });
            long periodoVerificacao = Math.max(250L, Wire.PERIODO_HB_MS / 2);
            this.scheduler.scheduleAtFixedRate(
                    () -> atualizarEstados(System.currentTimeMillis()),
                    periodoVerificacao,
                    periodoVerificacao,
                    TimeUnit.MILLISECONDS
            );
        } else {
            this.scheduler = null;
        }
    }

    public void onHeartbeat(String replicaId, long usados, long quota) {
        onHeartbeat(replicaId, usados, quota, System.currentTimeMillis());
    }

    public synchronized void onHeartbeat(String replicaId, long usados, long quota, long agoraMs) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor == null) {
            monitor = new HeartbeatMonitor(replicaId, usados, quota, agoraMs);
            monitores.put(replicaId, monitor);
            registarTransicao(replicaId, "NOVA", HeartbeatMonitor.EstadoReplica.VIVA.name());
        } else {
            HeartbeatMonitor.EstadoReplica antigo = monitor.onHeartbeat(usados, quota, agoraMs);
            if (antigo != null) {
                registarTransicao(replicaId, antigo.name(), HeartbeatMonitor.EstadoReplica.VIVA.name());
            }
        }
    }

    public synchronized void atualizarEstados(long agoraMs) {
        for (HeartbeatMonitor monitor : monitores.values()) {
            HeartbeatMonitor.EstadoReplica antigo = monitor.atualizarEstado(agoraMs);
            if (antigo != null) {
                registarTransicao(monitor.getReplicaId(), antigo.name(), monitor.getEstado().name());
            }
        }
    }

    /**
     * Escolhe até `count` réplicas (não MORTA, fora de `exclude`, com espaço livre suficiente)
     * e reserva `tamanho` em cada escolhida, tudo atomicamente na mesma secção sincronizada.
     */
    public synchronized List<String> reserveAndChoose(String chunkId,
                                                      long tamanho,
                                                      int count,
                                                      Set<String> exclude) {
        List<Placement.Candidato> candidatas = new ArrayList<>();
        for (HeartbeatMonitor monitor : monitores.values()) {
            if (monitor.getEstado() != HeartbeatMonitor.EstadoReplica.MORTA) {
                candidatas.add(new Placement.Candidato(monitor.getReplicaId(), monitor.getLivreEfetivo()));
            }
        }

        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatas, exclude);
        for (String id : escolhidas) {
            HeartbeatMonitor monitor = monitores.get(id);
            if (monitor != null) {
                monitor.reservar(tamanho);
            }
        }
        return escolhidas;
    }

    public synchronized void confirmarReserva(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.confirmarReserva(tamanho);
        }
    }

    public synchronized void libertar(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.libertarReserva(tamanho);
        }
    }

    public synchronized void removerReplica(String replicaId) {
        monitores.remove(replicaId);
    }

    public synchronized List<ReplicaSnapshot> snapshot() {
        List<ReplicaSnapshot> lista = new ArrayList<>(monitores.size());
        for (HeartbeatMonitor m : monitores.values()) {
            lista.add(new ReplicaSnapshot(
                    m.getReplicaId(),
                    m.getEstado(),
                    m.getUsados(),
                    m.getQuota(),
                    m.getReservados(),
                    m.getLivreEfetivo()
            ));
        }
        return lista;
    }

    public synchronized ReplicaSnapshot getReplica(String replicaId) {
        HeartbeatMonitor m = monitores.get(replicaId);
        if (m == null) {
            return null;
        }
        return new ReplicaSnapshot(
                m.getReplicaId(),
                m.getEstado(),
                m.getUsados(),
                m.getQuota(),
                m.getReservados(),
                m.getLivreEfetivo()
        );
    }

    private void registarTransicao(String replicaId, String antigo, String novo) {
        String detalhe = replicaId + " " + antigo + " -> " + novo;
        System.out.println("[ReplicaRegistry] ESTADO " + detalhe);
        if (arquivoLog != null) {
            arquivoLog.registarEvento("ESTADO", detalhe);
        }
    }

    @Override
    public void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }
}
