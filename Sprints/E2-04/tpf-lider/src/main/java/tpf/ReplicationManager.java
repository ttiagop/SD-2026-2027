package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class ReplicationManager implements AutoCloseable {

    private static final class ReplicacaoEmCurso {
        final String chunkId;
        final int tamanho;
        final String hdrB64;
        final String binB64;
        final Set<String> tentadas = new HashSet<>();
        final Set<String> pendentes = new HashSet<>();
        int ronda = 1;
        ScheduledFuture<?> timeoutTask;
        // E2-04: uma reparação é uma única ronda para destinos já escolhidos pelo reconciliador
        boolean reparacao;

        ReplicacaoEmCurso(String chunkId, int tamanho, String hdrB64, String binB64) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
            this.hdrB64 = hdrB64;
            this.binB64 = binB64;
        }
    }

    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final ArquivoLog arquivoLog;
    private final Pedidos pedidos = new Pedidos();

    private final Object replicacaoLock = new Object();
    private final Map<String, ReplicacaoEmCurso> emCurso = new HashMap<>();
    private final ScheduledExecutorService timeoutScheduler;

    public ReplicationManager(PubSubHub hub,
                              ReplicaRegistry registry,
                              Catalog catalog,
                              ArquivoLog arquivoLog) {
        this(hub, registry, catalog, arquivoLog, Wire.r());
    }

    public ReplicationManager(PubSubHub hub,
                              ReplicaRegistry registry,
                              Catalog catalog,
                              ArquivoLog arquivoLog,
                              int rAlvo) {
        this.hub = hub;
        this.registry = registry;
        this.catalog = catalog;
        this.arquivoLog = arquivoLog;
        Wire.setR(rAlvo);
        this.timeoutScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ack-timeout");
            t.setDaemon(true);
            return t;
        });

        // Ligar receção de mensagens do tópico tpf-lider em processo
        this.hub.setOnLiderMessage(this::onMensagemLider);
    }

    /**
     * Chamado quando um chunk termina de ser selado e gravado em selados/.
     */
    public void replicarChunk(String chunkId,
                              long lsnDe,
                              long lsnAte,
                              ChunkCrypto.SealedResult sealed) {
        int tamanho = sealed.ciphertext().length;
        try {
            catalog.adicionar(chunkId, lsnDe, lsnAte, tamanho);
        } catch (IOException e) {
            registarEvento("ERRO", "Falha ao adicionar chunk ao catalogo: " + chunkId + " (" + e.getMessage() + ")");
            return;
        }

        String saltB64 = Base64.getEncoder().encodeToString(sealed.salt());
        String nonceB64 = Base64.getEncoder().encodeToString(sealed.nonce());
        String hdrLine = sealed.keyVersion() + ";" + saltB64 + ";" + nonceB64 + System.lineSeparator();
        String hdrB64 = Base64.getEncoder().encodeToString(hdrLine.getBytes(StandardCharsets.UTF_8));
        String binB64 = Base64.getEncoder().encodeToString(sealed.ciphertext());

        ReplicacaoEmCurso rep = new ReplicacaoEmCurso(chunkId, tamanho, hdrB64, binB64);
        synchronized (replicacaoLock) {
            emCurso.put(chunkId, rep);
            iniciarRondaLocked(rep);
        }
    }

    private void iniciarRondaLocked(ReplicacaoEmCurso rep) {
        int rAlvo = Wire.r();
        int confirmadas = catalog.copias(rep.chunkId).size();
        int emFalta = rAlvo - confirmadas;
        if (emFalta <= 0) {
            encerrarReplicacaoLocked(rep);
            return;
        }

        List<String> escolhidas = registry.reserveAndChoose(rep.chunkId, rep.tamanho, emFalta, rep.tentadas);
        if (confirmadas + escolhidas.size() < rAlvo) {
            registarEvento("SUBREPLICADO", rep.chunkId + " " + (confirmadas + escolhidas.size()) + "/" + rAlvo);
        }

        if (escolhidas.isEmpty()) {
            // Nenhuma réplica elegível nesta ronda
            if (rep.ronda < Wire.MAX_RONDAS) {
                int rondaAtual = rep.ronda;
                rep.timeoutTask = timeoutScheduler.schedule(
                        () -> onTimeoutRonda(rep.chunkId, rondaAtual),
                        Wire.ACK_TIMEOUT_MS,
                        TimeUnit.MILLISECONDS
                );
            } else {
                registarEvento("SUBREPLICADO", rep.chunkId + " " + confirmadas + "/" + rAlvo);
                encerrarReplicacaoLocked(rep);
            }
            return;
        }

        String storeMsg = "STORE;" + rep.chunkId + ";" + rep.hdrB64 + ";" + rep.binB64;
        for (String replicaId : escolhidas) {
            rep.tentadas.add(replicaId);
            rep.pendentes.add(replicaId);
            registarEvento("STORE", rep.chunkId + " -> " + replicaId);
            hub.publish(PubSubHub.PREFIXO_REPLICA + replicaId, storeMsg);
        }

        int rondaAtual = rep.ronda;
        rep.timeoutTask = timeoutScheduler.schedule(
                () -> onTimeoutRonda(rep.chunkId, rondaAtual),
                Wire.ACK_TIMEOUT_MS,
                TimeUnit.MILLISECONDS
        );
    }

    private void onTimeoutRonda(String chunkId, int rondaEsperada) {
        synchronized (replicacaoLock) {
            ReplicacaoEmCurso rep = emCurso.get(chunkId);
            if (rep == null || rep.ronda != rondaEsperada) {
                return;
            }

            // Libertar reservas das réplicas que não confirmaram a tempo
            for (String pendente : rep.pendentes) {
                registry.libertar(pendente, rep.tamanho);
            }
            rep.pendentes.clear();
            rep.timeoutTask = null;

            int rAlvo = Wire.r();
            int confirmadas = catalog.copias(chunkId).size();
            if (confirmadas >= rAlvo || rep.reparacao) {
                // reparação: sem rondas extra; se falhou, o reconciliador tenta de novo na ronda seguinte
                encerrarReplicacaoLocked(rep);
                return;
            }

            if (rep.ronda < Wire.MAX_RONDAS) {
                rep.ronda++;
                registarEvento("RONDA", chunkId + " " + rep.ronda);
                iniciarRondaLocked(rep);
            } else {
                registarEvento("SUBREPLICADO", chunkId + " " + confirmadas + "/" + rAlvo);
                encerrarReplicacaoLocked(rep);
            }
        }
    }

    public void onMensagemLider(String idAutenticado, String payload) {
        if (payload == null || payload.isBlank()) {
            return;
        }
        String[] head = payload.split(";", 2);
        String tipo = head[0];

        switch (tipo) {
            case "HB" -> processarHeartbeat(idAutenticado, payload);
            case "INVENTARIO" -> processarInventario(idAutenticado, payload);
            case "ACK" -> processarAck(idAutenticado, payload);
            // E2-04: respostas a pedidos do líder
            case "DATA" -> processarResposta(idAutenticado, payload, 8, 2);
            case "POSSE" -> processarResposta(idAutenticado, payload, 4, 2);
            case "MANIFESTO" -> {
                String[] p = payload.split(";", -1);
                if (p.length != 7) {
                    registarEvento("ERRO", "MANIFESTO malformado de " + idAutenticado);
                    return;
                }
                pedidos.entregarManifesto(idAutenticado, p);
            }
            default -> registarEvento("ERRO", "Mensagem desconhecida em tpf-lider de " + idAutenticado + ": " + tipo);
        }
    }

    private void processarHeartbeat(String idAutenticado, String payload) {
        // HB;<id>;<usados>;<quota>[;<versaoManifesto>]  (E2-04 acrescenta a versão do manifesto)
        String[] p = payload.split(";", -1);
        if (p.length != 4 && p.length != 5) {
            registarEvento("ERRO", "HB malformado de " + idAutenticado);
            return;
        }
        String idMsg = p[1].trim();
        if (!idMsg.equals(idAutenticado)) {
            registarEvento("ERRO", "HB com id diferente da ligacao: msg=" + idMsg + ", auth=" + idAutenticado);
            return;
        }
        try {
            long usados = Long.parseLong(p[2].trim());
            long quota = Long.parseLong(p[3].trim());
            long versao = (p.length == 5) ? Long.parseLong(p[4].trim()) : -1L;
            registry.onHeartbeat(idAutenticado, usados, quota, versao, System.currentTimeMillis());
        } catch (NumberFormatException e) {
            registarEvento("ERRO", "HB com numeros invalidos de " + idAutenticado);
        }
    }

    private void processarInventario(String idAutenticado, String payload) {
        // E2-04: INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...
        // (o formato da E2-03, INVENTARIO;<replica>;<lista>, continua a ser aceite)
        String[] p = payload.split(";", -1);
        String pedido;
        String lista;
        if (p.length == 5) {
            pedido = p[2].trim();
            lista = p[4].trim();
        } else if (p.length == 3) {
            pedido = "0";
            lista = p[2].trim();
        } else {
            registarEvento("ERRO", "INVENTARIO malformado de " + idAutenticado);
            return;
        }
        String idMsg = p[1].trim();
        if (!idMsg.equals(idAutenticado)) {
            registarEvento("ERRO", "INVENTARIO com id diferente da ligacao: msg=" + idMsg + ", auth=" + idAutenticado);
            return;
        }
        int qtd = lista.isEmpty() ? 0 : lista.split(",").length;
        registarEvento("INVENTARIO", idAutenticado + " chunks=" + qtd + " pedido=" + pedido);
        String[] normalizado = new String[]{"INVENTARIO", idAutenticado, pedido, String.valueOf(qtd), lista};
        if (!pedidos.entregar(pedido, idAutenticado, normalizado)) {
            pedidos.entregarInventarioEspontaneo(idAutenticado, normalizado);
        }
    }

    /** DATA e POSSE: o campo <replica> tem de ser o id autenticado; <pedido> associa ao pedido. */
    private void processarResposta(String idAutenticado, String payload, int campos, int posPedido) {
        String[] p = payload.split(";", -1);
        if (p.length != campos) {
            registarEvento("ERRO", p[0] + " malformado de " + idAutenticado);
            return;
        }
        if (!p[1].trim().equals(idAutenticado)) {
            registarEvento("ERRO", p[0] + " com id diferente da ligacao: msg=" + p[1] + ", auth=" + idAutenticado);
            return;
        }
        pedidos.entregar(p[posPedido].trim(), idAutenticado, p);
    }

    private void processarAck(String idAutenticado, String payload) {
        // ACK;<id>;<chunkId>;<sha256>
        String[] p = payload.split(";", -1);
        if (p.length != 4) {
            registarEvento("ACK-REJEITADO", "? " + idAutenticado + " formato-invalido");
            return;
        }
        String idMsg = p[1].trim();
        String chunkId = p[2].trim();
        String sha256 = p[3].trim();

        // 1. O <id> da mensagem tem de coincidir com o id autenticado da ligação
        if (!idMsg.equals(idAutenticado)) {
            registarEvento("ACK-REJEITADO", chunkId + " " + idMsg + " id-nao-corresponde-a-ligacao(" + idAutenticado + ")");
            return;
        }

        // 2. O hash devolvido tem de ser igual ao chunkId
        if (!sha256.equalsIgnoreCase(chunkId)) {
            registarEvento("ACK-REJEITADO", chunkId + " " + idAutenticado + " hash-invalido");
            return;
        }

        // 3. A réplica tem de ter recebido STORE deste chunk
        synchronized (replicacaoLock) {
            ReplicacaoEmCurso rep = emCurso.get(chunkId);
            if (rep == null || !rep.pendentes.remove(idAutenticado)) {
                registarEvento("ACK-REJEITADO", chunkId + " " + idAutenticado + " store-nao-pendente");
                return;
            }

            registry.confirmarReserva(idAutenticado, rep.tamanho);
            registarEvento("ACK", chunkId + " " + idAutenticado);

            try {
                boolean passouADuravel = catalog.confirmar(chunkId, idAutenticado, Wire.r());
                if (passouADuravel) {
                    registarEvento("DURAVEL", chunkId);
                }
            } catch (IOException e) {
                registarEvento("ERRO", "Falha ao atualizar catalogo apos ACK de " + idAutenticado + ": " + e.getMessage());
            }

            if (rep.reparacao ? rep.pendentes.isEmpty() : catalog.copias(chunkId).size() >= Wire.r()) {
                encerrarReplicacaoLocked(rep);
            }
        }
    }

    private void encerrarReplicacaoLocked(ReplicacaoEmCurso rep) {
        if (rep.timeoutTask != null) {
            rep.timeoutTask.cancel(false);
            rep.timeoutTask = null;
        }
        for (String pendente : rep.pendentes) {
            registry.libertar(pendente, rep.tamanho);
        }
        rep.pendentes.clear();
        emCurso.remove(rep.chunkId);
    }

    public int getRAlvo() {
        return Wire.r();
    }

    public Pedidos getPedidos() {
        return pedidos;
    }

    /** E2-04: há uma escrita ou reparação em curso para este chunk? (o reconciliador não lhe toca) */
    public boolean emCurso(String chunkId) {
        synchronized (replicacaoLock) {
            return emCurso.containsKey(chunkId);
        }
    }

    public int reparacoesEmCurso() {
        synchronized (replicacaoLock) {
            int n = 0;
            for (ReplicacaoEmCurso r : emCurso.values()) {
                if (r.reparacao) {
                    n++;
                }
            }
            return n;
        }
    }

    /**
     * E2-04: envia STORE de reparação aos destinos já reservados pelo reconciliador. O ACK segue o
     * mesmo caminho da escrita normal (processarAck), que acrescenta a réplica ao catálogo e confirma
     * a reserva; ao fim de ACK_TIMEOUT_MS as reservas que ficaram por confirmar são libertadas.
     * Devolve false (e liberta as reservas) se já houver uma escrita em curso para o chunk.
     */
    public boolean enviarReparacao(String chunkId, ChunkCrypto.SealedResult sealed, List<String> destinos) {
        int tamanho = sealed.ciphertext().length;
        String hdrB64 = Base64.getEncoder().encodeToString(ChunkCrypto.hdrLine(sealed).getBytes(StandardCharsets.UTF_8));
        String binB64 = Base64.getEncoder().encodeToString(sealed.ciphertext());
        synchronized (replicacaoLock) {
            if (emCurso.containsKey(chunkId)) {
                for (String d : destinos) {
                    registry.libertar(d, tamanho);
                }
                return false;
            }
            ReplicacaoEmCurso rep = new ReplicacaoEmCurso(chunkId, tamanho, hdrB64, binB64);
            rep.reparacao = true;
            rep.ronda = Wire.MAX_RONDAS;
            emCurso.put(chunkId, rep);
            String storeMsg = "STORE;" + chunkId + ";" + hdrB64 + ";" + binB64;
            for (String destino : destinos) {
                rep.tentadas.add(destino);
                rep.pendentes.add(destino);
                hub.publish(PubSubHub.PREFIXO_REPLICA + destino, storeMsg);
            }
            int rondaAtual = rep.ronda;
            rep.timeoutTask = timeoutScheduler.schedule(
                    () -> onTimeoutRonda(chunkId, rondaAtual),
                    Wire.ACK_TIMEOUT_MS,
                    TimeUnit.MILLISECONDS
            );
            return true;
        }
    }

    private void registarEvento(String evento, String detalhe) {
        System.out.println("[ReplicationManager] " + evento + " " + detalhe);
        if (arquivoLog != null) {
            arquivoLog.registarEvento(evento, detalhe);
        }
    }

    @Override
    public void close() {
        synchronized (replicacaoLock) {
            for (ReplicacaoEmCurso rep : emCurso.values()) {
                if (rep.timeoutTask != null) {
                    rep.timeoutTask.cancel(false);
                }
            }
            emCurso.clear();
        }
        timeoutScheduler.shutdownNow();
    }
}
