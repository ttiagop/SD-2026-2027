package tpf;

import java.util.List;
import java.util.function.Consumer;

/**
 * E2-04: lógica dos comandos, partilhada pelo BotListener (Discord) e pelo LiderConsola.
 * Os métodos devolvem texto; quem chama decide como o mostra (mensagem, anexo ou consola).
 */
public final class Comandos {

    private final Lider lider;

    public Comandos(Lider lider) {
        this.lider = lider;
    }

    public String estado() {
        int rAlvo = Wire.r();
        List<ReplicaRegistry.ReplicaSnapshot> replicas = lider.registry.snapshot();
        Catalog.ResumoCatalogo resumo = lider.catalog.resumo(rAlvo);
        int menos = 0;
        int exato = 0;
        int mais = 0;
        for (Catalog.EntradaCatalogo e : lider.catalog.todas()) {
            int n = lider.catalog.copiasNaoMortas(e.getChunkId(), lider.registry).size();
            if (n < rAlvo) {
                menos++;
            } else if (n == rAlvo) {
                exato++;
            } else {
                mais++;
            }
        }

        StringBuilder sb = new StringBuilder();
        sb.append("**Estado do Arquivo** (R=").append(rAlvo)
                .append(", W=").append(Wire.acksNecessarios(rAlvo))
                .append(", manifesto v").append(lider.reconciler.getVersaoManifesto())
                .append(", ultimo LSN ").append(lider.arquivoLog.getLastLsn()).append(")\n\n");
        sb.append("**Réplicas:**\n");
        if (replicas.isEmpty()) {
            sb.append("- (nenhuma)\n");
        }
        for (ReplicaRegistry.ReplicaSnapshot r : replicas) {
            int chunksNaReplica = resumo.chunksPorReplica().getOrDefault(r.id(), 0);
            double pct = r.quota() > 0 ? 100.0 * r.usados() / r.quota() : 0;
            sb.append("- `").append(r.id()).append("`: **").append(r.estado().name()).append("**")
                    .append(" | ocupação: ").append(r.usados()).append("/").append(r.quota())
                    .append(String.format(" B (%.1f%%)", pct))
                    .append(" | chunks: ").append(chunksNaReplica)
                    .append(" | manifesto v").append(r.versaoManifesto())
                    .append('\n');
        }
        sb.append("\n**Chunks:** ").append(lider.catalog.tamanho())
                .append(" (DURAVEL ").append(resumo.totalDuraveis())
                .append(", SELADO ").append(resumo.totalSelados()).append(")\n");
        sb.append("- com menos de R cópias: ").append(menos).append('\n');
        sb.append("- com exatamente R cópias: ").append(exato).append('\n');
        sb.append("- com mais de R cópias: ").append(mais).append('\n');
        sb.append("- reparações em curso: ").append(lider.replicationManager.reparacoesEmCurso()).append('\n');
        sb.append("- chunk aberto: ").append(lider.chunkManager.resumoAberto());
        return sb.toString();
    }

    public String configR(long n) {
        if (n < 1 || n > 10) {
            return "Erro: R tem de estar entre 1 e 10.";
        }
        int antigo = Wire.r();
        Wire.setR((int) n);
        lider.arquivoLog.registarEvento("CONFIG_R", antigo + "->" + n);
        return "Fator de replicação alterado de " + antigo + " para " + n
                + ". O reconciliador converge para o novo valor nas próximas rondas.";
    }

    public Recovery.Resultado recuperar(long de, long ate) {
        return lider.recovery.recuperar(de, ate);
    }

    public static String formatarRegistos(List<Registo> registos) {
        StringBuilder sb = new StringBuilder();
        for (Registo r : registos) {
            sb.append(r.getLsn()).append(" | ").append(r.getAutor()).append(" | #").append(r.getCanal())
                    .append(" | ").append(r.getTexto()).append('\n');
        }
        return sb.toString();
    }

    public String token() {
        return lider.hub.gerarToken();
    }

    public String removerReplica(String id) throws Exception {
        boolean removida = lider.hub.removerReplica(id);
        lider.registry.removerReplica(id);
        lider.arquivoLog.registarEvento("REPLICA-REMOVIDA", id);
        return removida ? "Réplica `" + id + "` revogada e desligada." : "Réplica `" + id + "` não estava registada.";
    }

    /** Injeta n registos sintéticos pelo mesmo caminho dos registos reais, numa thread própria. */
    public void rajada(long n, long intervaloMs, String autor, String canal, Consumer<String> fim) {
        new Thread(() -> {
            long lsnInicial = 0;
            long lsnFinal = 0;
            try {
                // -Dtpf.rajadaBytes=<b> alonga cada registo sintético até b bytes (ensaio 11(b): encher as quotas em minutos)
                int alvo = Integer.getInteger("tpf.rajadaBytes", 0);
                for (int i = 1; i <= n; i++) {
                    StringBuilder texto = new StringBuilder("Registo sintetico #" + i + " de " + n);
                    while (texto.length() < alvo) {
                        texto.append(" lorem-").append(texto.length());
                    }
                    Registo r = lider.arquivoLog.registar("rajada:" + autor, canal, texto.toString());
                    if (i == 1) {
                        lsnInicial = r.getLsn();
                    }
                    lsnFinal = r.getLsn();
                    if (intervaloMs > 0 && i < n) {
                        Thread.sleep(intervaloMs);
                    }
                }
                fim.accept("Rajada concluída: " + n + " registos (LSN " + lsnInicial + ".." + lsnFinal + ").");
            } catch (Exception e) {
                fim.accept("Erro na rajada (último LSN " + lsnFinal + "): " + e.getMessage());
            }
        }, "rajada-worker").start();
    }
}
