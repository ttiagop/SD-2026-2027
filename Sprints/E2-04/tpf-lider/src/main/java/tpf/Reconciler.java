package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * E2-04: reconciliador periódico. Cada ronda (a cada RECONCILIACAO_MS, numa thread própria):
 * <ol>
 *   <li>repararSubreplicados(): chunks com menos de R cópias em réplicas não MORTA recebem novas cópias;</li>
 *   <li>removerExcesso(): chunks com mais de R cópias perdem as das réplicas com menos espaço livre;</li>
 *   <li>desafiarPosse(): um desafio de posse a uma réplica e a um chunk escolhidos ao acaso;</li>
 *   <li>publicarManifesto(): se o catálogo mudou (no máximo a cada MANIFESTO_MS), cifra-o e envia-o.</li>
 * </ol>
 * onInventario() trata os INVENTARIO enviados pelas réplicas depois de cada ligação (anti-entropia).
 */
public class Reconciler implements AutoCloseable, Recovery.ReconcilerVersao {

    public static final String VERSAO_MANIFESTO_FILE = "manifesto-versao.txt";

    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final ReplicationManager replicationManager;
    private final ArquivoLog arquivoLog;
    private final Desafios desafios;
    private final Recovery recovery;
    private final byte[] masterKey;
    private final Path versaoPath = Paths.get(VERSAO_MANIFESTO_FILE);

    private final ScheduledExecutorService scheduler;
    private final Random random = new Random();
    private final AtomicBoolean ativo = new AtomicBoolean(false);

    // Estado só tocado pela thread do reconciliador (ronda) ou protegido por "this"
    private final Set<String> subreplicadosAssinalados = new HashSet<>();
    private final Set<String> mortasTratadas = new HashSet<>();
    private final Map<String, Long> desafiosPendentes = new ConcurrentHashMap<>();
    private long versaoManifesto;
    private long alteracoesPublicadas = -1;
    private long ultimaPublicacaoMs = 0;
    private String ultimoManifestoMsg;

    public Reconciler(PubSubHub hub, ReplicaRegistry registry, Catalog catalog,
                      ReplicationManager replicationManager, ArquivoLog arquivoLog,
                      Desafios desafios, Recovery recovery, byte[] masterKey) throws IOException {
        this.hub = hub;
        this.registry = registry;
        this.catalog = catalog;
        this.replicationManager = replicationManager;
        this.arquivoLog = arquivoLog;
        this.desafios = desafios;
        this.recovery = recovery;
        this.masterKey = masterKey;
        this.versaoManifesto = lerVersao();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "reconciliador");
            t.setDaemon(true);
            return t;
        });
        replicationManager.getPedidos().setTratadorInventarioEspontaneo(this::onInventario);
    }

    public void iniciar() {
        if (ativo.compareAndSet(false, true)) {
            scheduler.scheduleWithFixedDelay(this::rondaSegura, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS,
                    TimeUnit.MILLISECONDS);
        }
    }

    private void rondaSegura() {
        try {
            ronda();
        } catch (Throwable t) {
            evento("ERRO", "reconciliador: " + t);
            t.printStackTrace();
        }
    }

    /** Uma ronda completa, pela ordem pedida no enunciado. */
    public void ronda() {
        registry.atualizarEstados(System.currentTimeMillis());
        esquecerCopiasDeMortas();
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto();
    }

    // ------------------------------------------------------------------ estados

    /**
     * Quando uma réplica passa a MORTA, as suas cópias deixam de estar no catálogo (Figura 4, t=50).
     * Se regressar, o INVENTARIO volta a acrescentá-las e o excesso é removido.
     */
    private void esquecerCopiasDeMortas() {
        for (ReplicaRegistry.ReplicaSnapshot r : registry.snapshot()) {
            if (r.estado() == HeartbeatMonitor.EstadoReplica.MORTA) {
                if (mortasTratadas.add(r.id())) {
                    int n = 0;
                    for (Catalog.EntradaCatalogo e : catalog.todas()) {
                        if (e.getReplicas().contains(r.id()) && removerDoCatalogo(e.getChunkId(), r.id())) {
                            n++;
                        }
                    }
                    evento("COPIAS_PERDIDAS", r.id() + ";" + n);
                }
            } else {
                mortasTratadas.remove(r.id());
            }
        }
    }

    // ------------------------------------------------------------------ 1. reparação

    private record Falta(Catalog.EntradaCatalogo entrada, Set<String> copias) { }

    public void repararSubreplicados() {
        int rAlvo = Wire.r();
        // fila de prioridade: menos cópias primeiro (um chunk com 1 cópia antes de um com 2)
        PriorityQueue<Falta> fila = new PriorityQueue<>(
                Comparator.comparingInt((Falta f) -> f.copias().size())
                        .thenComparingLong(f -> f.entrada().getLsnDe()));
        Set<String> aindaSub = new HashSet<>();
        for (Catalog.EntradaCatalogo e : catalog.todas()) {
            if (replicationManager.emCurso(e.getChunkId())) {
                continue; // escrita ou reparação a decorrer: os ACK ainda não chegaram
            }
            Set<String> copias = catalog.copiasNaoMortas(e.getChunkId(), registry);
            if (copias.size() < rAlvo) {
                aindaSub.add(e.getChunkId());
                if (subreplicadosAssinalados.add(e.getChunkId())) {
                    evento("SUBREPLICADO", e.getChunkId() + ";" + copias.size() + "/" + rAlvo);
                }
                fila.add(new Falta(e, copias));
            }
        }
        subreplicadosAssinalados.retainAll(aindaSub);

        int reparados = 0;
        while (!fila.isEmpty() && reparados < Wire.REPARACOES_POR_RONDA) {
            Falta f = fila.poll();
            if (reparar(f.entrada(), f.copias(), rAlvo)) {
                reparados++;
            }
        }
    }

    private boolean reparar(Catalog.EntradaCatalogo e, Set<String> copias, int rAlvo) {
        String chunkId = e.getChunkId();
        int emFalta = rAlvo - copias.size();
        Set<String> excluir = new HashSet<>(e.getReplicas());
        excluir.addAll(copias);
        List<String> destinos = registry.reserveAndChoose(chunkId, e.getTamanho(), emFalta, excluir);
        if (destinos.isEmpty()) {
            return false; // nenhuma réplica com espaço: tenta-se na ronda seguinte
        }

        // Bytes: do disco do líder (selados/) ou, se já lá não estiverem, de uma réplica viva
        String origem = "lider";
        ChunkCrypto.SealedResult sealed = null;
        try {
            sealed = ChunkCrypto.loadFromDisk(chunkId, Paths.get("."));
            if (sealed != null && !ChunkCrypto.computeSha256Hex(sealed.ciphertext()).equalsIgnoreCase(chunkId)) {
                sealed = null;
            }
        } catch (IOException | RuntimeException ex) {
            sealed = null;
        }
        if (sealed == null) {
            Recovery.Obtido obtido = recovery.pedirChunk(chunkId, copias, false);
            if (obtido != null) {
                sealed = obtido.sealed();
                origem = obtido.replica();
            }
        }
        if (sealed == null) {
            for (String d : destinos) {
                registry.libertar(d, e.getTamanho());
            }
            evento("ERRO", "reparacao sem fonte para " + chunkId);
            return false;
        }

        if (!replicationManager.enviarReparacao(chunkId, sealed, destinos)) {
            return false;
        }
        for (String destino : destinos) {
            evento("REPARACAO", chunkId + ";" + origem + ";" + destino);
        }
        return true;
    }

    // ------------------------------------------------------------------ 2. excesso

    public void removerExcesso() {
        int rAlvo = Wire.r();
        Map<String, Long> livre = new java.util.HashMap<>();
        for (ReplicaRegistry.ReplicaSnapshot r : registry.snapshot()) {
            livre.put(r.id(), r.livreEfetivo());
        }
        for (Catalog.EntradaCatalogo e : catalog.todas()) {
            if (replicationManager.emCurso(e.getChunkId())) {
                continue;
            }
            Set<String> copias = catalog.copiasNaoMortas(e.getChunkId(), registry);
            if (copias.size() <= rAlvo) {
                continue;
            }
            evento("EXCESSO", e.getChunkId() + ";" + copias.size() + "/" + rAlvo);
            // apaga primeiro das réplicas com menos espaço livre; só das VIVA, que recebem o DELETE
            List<String> ordem = new ArrayList<>();
            for (String r : copias) {
                if (registry.viva(r)) {
                    ordem.add(r);
                }
            }
            ordem.sort(Comparator.comparingLong((String r) -> livre.getOrDefault(r, 0L)).thenComparing(r -> r));
            int aRemover = copias.size() - rAlvo;
            for (int i = 0; i < aRemover && i < ordem.size(); i++) {
                String r = ordem.get(i);
                apagarNaReplica(e.getChunkId(), r, e.getTamanho(), "excesso");
                livre.merge(r, (long) e.getTamanho(), Long::sum);
            }
        }
    }

    private void apagarNaReplica(String chunkId, String replica, long tamanho, String motivo) {
        hub.publish(PubSubHub.PREFIXO_REPLICA + replica, "DELETE;" + chunkId);
        removerDoCatalogo(chunkId, replica);
        registry.descontarUsados(replica, tamanho);
        evento("REMOVIDO", chunkId + ";" + replica + ";" + motivo);
    }

    private boolean removerDoCatalogo(String chunkId, String replica) {
        try {
            return catalog.removerReplica(chunkId, replica);
        } catch (IOException ex) {
            evento("ERRO", "catalogo: " + ex.getMessage());
            return false;
        }
    }

    // ------------------------------------------------------------------ 3. desafios de posse

    public void desafiarPosse() {
        // pares (réplica VIVA, chunk que o catálogo lhe atribui e com desafios por usar)
        List<String[]> pares = new ArrayList<>();
        Set<String> vivas = new HashSet<>(registry.vivas());
        for (Catalog.EntradaCatalogo e : catalog.todas()) {
            if (replicationManager.emCurso(e.getChunkId()) || !desafios.temDisponiveis(e.getChunkId())) {
                continue;
            }
            for (String r : e.getReplicas()) {
                if (vivas.contains(r) && !desafiosPendentes.containsKey(r + "|" + e.getChunkId())) {
                    pares.add(new String[]{r, e.getChunkId()});
                }
            }
        }
        if (pares.isEmpty()) {
            return;
        }
        String[] par = pares.get(random.nextInt(pares.size()));
        desafiar(par[0], par[1]);
    }

    /** Envia um POSSE? e verifica a resposta (ou a falta dela) ao fim de ACK_TIMEOUT_MS. */
    public void desafiar(String replica, String chunkId) {
        Desafios.Desafio d;
        try {
            d = desafios.proximo(chunkId);
        } catch (IOException ex) {
            evento("ERRO", "desafios: " + ex.getMessage());
            return;
        }
        if (d == null) {
            return; // desafios esgotados para este chunk
        }
        Pedidos pedidos = replicationManager.getPedidos();
        String pedido = pedidos.novo();
        String chave = replica + "|" + chunkId;
        desafiosPendentes.put(chave, System.currentTimeMillis());
        AtomicBoolean respondido = new AtomicBoolean(false);
        pedidos.registar(pedido, (rep, campos) -> {
            // POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>
            if (!rep.equals(replica) || !respondido.compareAndSet(false, true)) {
                return;
            }
            pedidos.remover(pedido);
            desafiosPendentes.remove(chave);
            if (campos[3].trim().equalsIgnoreCase(d.esperado())) {
                evento("POSSE_OK", chunkId + ";" + replica);
            } else {
                possefalhou(chunkId, replica, "resposta-errada");
            }
        });
        evento("POSSE?", chunkId + ";" + replica + ";" + d.inicio() + ";" + d.comprimento());
        hub.publish(PubSubHub.PREFIXO_REPLICA + replica,
                "POSSE?;" + pedido + ";" + chunkId + ";" + d.inicio() + ";" + d.comprimento() + ";" + d.nonceB64());
        scheduler.schedule(() -> {
            if (respondido.compareAndSet(false, true)) {
                pedidos.remover(pedido);
                desafiosPendentes.remove(chave);
                possefalhou(chunkId, replica, "sem-resposta");
            }
        }, Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void possefalhou(String chunkId, String replica, String motivo) {
        evento("POSSE_FALHOU", chunkId + ";" + replica + ";" + motivo);
        // retira a cópia do catálogo e pede à réplica que apague os bytes que não servem;
        // a reparação acontece na ronda seguinte
        Catalog.EntradaCatalogo e = catalog.getEntrada(chunkId);
        apagarNaReplica(chunkId, replica, e == null ? 0 : e.getTamanho(), "posse");
    }

    // ------------------------------------------------------------------ 4. manifesto

    public synchronized void publicarManifesto() {
        long agora = System.currentTimeMillis();
        long alteracoes = catalog.getAlteracoes();
        boolean mudou = alteracoes != alteracoesPublicadas && catalog.tamanho() > 0;
        if (mudou && agora - ultimaPublicacaoMs >= Wire.MANIFESTO_MS) {
            try {
                long nova = versaoManifesto + 1;
                byte[] texto = catalog.paraManifesto(nova);
                byte[] padded = new byte[((texto.length + Wire.PAD_BYTES - 1) / Wire.PAD_BYTES) * Wire.PAD_BYTES];
                System.arraycopy(texto, 0, padded, 0, texto.length);
                ChunkCrypto.SealedResult s = ChunkCrypto.seal(padded, masterKey);
                versaoManifesto = nova;
                gravarVersao(nova);
                alteracoesPublicadas = alteracoes;
                ultimaPublicacaoMs = agora;
                Base64.Encoder b64 = Base64.getEncoder();
                ultimoManifestoMsg = "MANIFESTO;" + nova + ";" + s.chunkId() + ";" + s.keyVersion() + ";"
                        + b64.encodeToString(s.salt()) + ";" + b64.encodeToString(s.nonce()) + ";"
                        + b64.encodeToString(s.ciphertext());
                List<String> vivas = registry.vivas();
                for (String r : vivas) {
                    hub.publish(PubSubHub.PREFIXO_REPLICA + r, ultimoManifestoMsg);
                }
                evento("MANIFESTO", nova + ";chunks=" + catalog.tamanho() + ";replicas=" + String.join(",", vivas));
            } catch (GeneralSecurityException | IOException ex) {
                evento("ERRO", "manifesto: " + ex.getMessage());
            }
            return;
        }
        // réplica nova ou que regressou com uma versão antiga: envia-lhe a versão atual
        if (ultimoManifestoMsg != null) {
            for (ReplicaRegistry.ReplicaSnapshot r : registry.snapshot()) {
                if (r.estado() == HeartbeatMonitor.EstadoReplica.VIVA && r.versaoManifesto() < versaoManifesto) {
                    hub.publish(PubSubHub.PREFIXO_REPLICA + r.id(), ultimoManifestoMsg);
                }
            }
        }
    }

    public synchronized long getVersaoManifesto() {
        return versaoManifesto;
    }

    /** Depois de uma recuperação total, a próxima versão tem de ser superior à mais alta recuperada. */
    @Override
    public synchronized void definirVersaoMinima(long versao) {
        if (versao > versaoManifesto) {
            versaoManifesto = versao;
            try {
                gravarVersao(versao);
            } catch (IOException ex) {
                evento("ERRO", "manifesto-versao: " + ex.getMessage());
            }
        }
    }

    private long lerVersao() {
        try {
            if (Files.exists(versaoPath)) {
                return Long.parseLong(Files.readString(versaoPath, StandardCharsets.UTF_8).trim());
            }
        } catch (IOException | NumberFormatException ignored) { }
        return 0;
    }

    private void gravarVersao(long v) throws IOException {
        Path tmp = versaoPath.resolveSibling(VERSAO_MANIFESTO_FILE + ".tmp");
        Files.writeString(tmp, Long.toString(v), StandardCharsets.UTF_8);
        Files.move(tmp, versaoPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    // ------------------------------------------------------------------ inventário

    /**
     * INVENTARIO espontâneo (depois de cada ligação). Cópias de chunks conhecidos que não estavam
     * registadas voltam a contar; chunks que o catálogo não conhece são apagados na réplica.
     * O excesso que daqui resulte é removido na ronda seguinte.
     */
    public void onInventario(String replica, String[] campos) {
        if (!ativo.get()) {
            return; // durante a recuperação total, os inventários são tratados pela Recovery
        }
        Set<String> ids = new LinkedHashSet<>();
        if (!campos[4].isBlank()) {
            for (String c : campos[4].split(",")) {
                if (!c.isBlank()) {
                    ids.add(c.trim());
                }
            }
        }
        int acrescentadas = 0;
        for (String chunkId : ids) {
            if (catalog.contem(chunkId)) {
                try {
                    if (catalog.adicionarReplica(chunkId, replica)) {
                        acrescentadas++;
                    }
                } catch (IOException ex) {
                    evento("ERRO", "catalogo: " + ex.getMessage());
                }
            } else if (!replicationManager.emCurso(chunkId)) {
                hub.publish(PubSubHub.PREFIXO_REPLICA + replica, "DELETE;" + chunkId);
                evento("REMOVIDO", chunkId + ";" + replica + ";desconhecido");
            }
        }
        // cópias que o catálogo atribui à réplica mas que ela já não tem
        int retiradas = 0;
        for (Catalog.EntradaCatalogo e : catalog.todas()) {
            if (e.getReplicas().contains(replica) && !ids.contains(e.getChunkId())
                    && !replicationManager.emCurso(e.getChunkId())) {
                if (removerDoCatalogo(e.getChunkId(), replica)) {
                    retiradas++;
                }
            }
        }
        evento("INVENTARIO_APLICADO", replica + ";chunks=" + ids.size() + ";acrescentadas=" + acrescentadas
                + ";retiradas=" + retiradas);
    }

    private void evento(String evento, String detalhe) {
        System.out.println("[Reconciler] " + evento + " " + detalhe);
        if (arquivoLog != null) {
            arquivoLog.registarEvento(evento, detalhe);
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
