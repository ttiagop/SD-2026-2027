package tpf;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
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
            long livreEfetivo,
            long versaoManifesto,
            double atrasoMedioMs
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

    /**
     * E2-04: no arranque do líder, as réplicas de replicas.txt entram como se tivessem
     * enviado um HB agora, com quota desconhecida (0). Assim, as cópias que o catálogo lhes
     * atribui contam durante MORTA_MS, em vez de serem reparadas logo no arranque, e só são
     * escolhidas para novos chunks depois do primeiro HB real (que traz a quota).
     */
    public synchronized void preRegistar(Collection<String> ids, long agoraMs) {
        for (String id : ids) {
            monitores.computeIfAbsent(id, k -> new HeartbeatMonitor(k, 0L, 0L, agoraMs));
        }
    }

    public void onHeartbeat(String replicaId, long usados, long quota) {
        onHeartbeat(replicaId, usados, quota, -1L, System.currentTimeMillis());
    }

    /** Assinatura da E2-03 (o 4.º argumento é o instante), mantida para os testes. */
    public void onHeartbeat(String replicaId, long usados, long quota, long agoraMs) {
        onHeartbeat(replicaId, usados, quota, -1L, agoraMs);
    }

    public synchronized void onHeartbeat(String replicaId, long usados, long quota, long versaoManifesto, long agoraMs) {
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
        if (versaoManifesto >= 0) {
            monitor.setVersaoManifesto(versaoManifesto);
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

    /** E2-04: depois de um DELETE, o espaço deixa de contar até o HB seguinte o confirmar. */
    public synchronized void descontarUsados(String replicaId, long tamanho) {
        HeartbeatMonitor monitor = monitores.get(replicaId);
        if (monitor != null) {
            monitor.descontarUsados(tamanho);
        }
    }

    public synchronized void removerReplica(String replicaId) {
        monitores.remove(replicaId);
    }

    public synchronized HeartbeatMonitor.EstadoReplica estado(String replicaId) {
        HeartbeatMonitor m = monitores.get(replicaId);
        return m == null ? null : m.getEstado();
    }

    public synchronized boolean naoMorta(String replicaId) {
        HeartbeatMonitor m = monitores.get(replicaId);
        return m != null && m.getEstado() != HeartbeatMonitor.EstadoReplica.MORTA;
    }

    public synchronized boolean viva(String replicaId) {
        HeartbeatMonitor m = monitores.get(replicaId);
        return m != null && m.getEstado() == HeartbeatMonitor.EstadoReplica.VIVA;
    }

    public synchronized List<String> vivas() {
        List<String> out = new ArrayList<>();
        for (HeartbeatMonitor m : monitores.values()) {
            if (m.getEstado() == HeartbeatMonitor.EstadoReplica.VIVA) {
                out.add(m.getReplicaId());
            }
        }
        return out;
    }

    /**
     * E2-04 (recuperação): das réplicas indicadas, devolve as não MORTA, ordenadas pelo
     * tempo de resposta estimado a partir dos últimos heartbeats (menor atraso primeiro).
     */
    public synchronized List<String> ordenarPorResposta(Collection<String> ids) {
        List<HeartbeatMonitor> lista = new ArrayList<>();
        for (String id : ids) {
            HeartbeatMonitor m = monitores.get(id);
            if (m != null && m.getEstado() != HeartbeatMonitor.EstadoReplica.MORTA) {
                lista.add(m);
            }
        }
        lista.sort(Comparator
                .comparing((HeartbeatMonitor m) -> m.getEstado() != HeartbeatMonitor.EstadoReplica.VIVA)
                .thenComparingDouble(HeartbeatMonitor::getAtrasoMedioMs)
                .thenComparing(HeartbeatMonitor::getReplicaId));
        List<String> out = new ArrayList<>();
        for (HeartbeatMonitor m : lista) {
            out.add(m.getReplicaId());
        }
        return out;
    }

    public synchronized List<ReplicaSnapshot> snapshot() {
        List<ReplicaSnapshot> lista = new ArrayList<>(monitores.size());
        for (HeartbeatMonitor m : monitores.values()) {
            lista.add(snapshotDe(m));
        }
        return lista;
    }

    public synchronized ReplicaSnapshot getReplica(String replicaId) {
        HeartbeatMonitor m = monitores.get(replicaId);
        return m == null ? null : snapshotDe(m);
    }

    private static ReplicaSnapshot snapshotDe(HeartbeatMonitor m) {
        return new ReplicaSnapshot(
                m.getReplicaId(),
                m.getEstado(),
                m.getUsados(),
                m.getQuota(),
                m.getReservados(),
                m.getLivreEfetivo(),
                m.getVersaoManifesto(),
                m.getAtrasoMedioMs()
        );
    }

    private void registarTransicao(String replicaId, String antigo, String novo) {
        String detalhe = replicaId + " " + antigo + " -> " + novo;
        System.out.println("[ReplicaRegistry] ESTADO " + detalhe);
        if (arquivoLog == null) {
            return;
        }
        arquivoLog.registarEvento("ESTADO", detalhe);
        // E2-04: eventos com o nome pedido no enunciado
        if ("SUSPEITA".equals(novo)) {
            arquivoLog.registarEvento("SUSPEITA", replicaId);
        } else if ("MORTA".equals(novo)) {
            arquivoLog.registarEvento("MORTA", replicaId);
        } else if ("MORTA".equals(antigo) && "VIVA".equals(novo)) {
            arquivoLog.registarEvento("REGRESSO", replicaId);
        }
    }

    @Override
    public void close() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }
}
