package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Set;

/**
 * E2-04: monta os componentes do líder (sem Discord), para serem usados pelo LeaderBot (JDA)
 * e pelo LiderConsola (modo de teste sem Discord). Também decide, no arranque, se é preciso
 * uma recuperação total: master.key existe, catalogo.txt não existe e há réplicas registadas.
 */
public final class Lider implements AutoCloseable {

    public final byte[] masterKey;
    public final ArquivoLog arquivoLog;
    public final ChunkManager chunkManager;
    public final Catalog catalog;
    public final ReplicaRegistry registry;
    public final PubSubHub hub;
    public final ReplicationManager replicationManager;
    public final Desafios desafios;
    public final Recovery recovery;
    public final Reconciler reconciler;
    public final Comandos comandos;

    public Lider() throws Exception {
        Path mk = Paths.get(MasterKey.DEFAULT_FILE_NAME);
        boolean recuperacaoTotal = Recovery.precisaRecuperacaoTotal(
                mk, Paths.get(Catalog.DEFAULT_CATALOGO_FILE), Paths.get(PubSubHub.DEFAULT_REPLICAS_FILE));
        if (!Files.exists(mk)) {
            System.out.println("Aviso: master.key nao existe; vai ser gerada uma nova (os dados antigos ficam ilegiveis).");
        }
        masterKey = MasterKey.carregarOuGerar(mk);

        arquivoLog = new ArquivoLog();
        if (recuperacaoTotal) {
            arquivoLog.registarEvento("ARRANQUE", "recuperacao total (sem catalogo.txt)");
        } else {
            arquivoLog.registarEvento("ARRANQUE", "normal");
        }
        chunkManager = new ChunkManager(masterKey, arquivoLog);
        arquivoLog.setChunkManager(chunkManager);
        catalog = new Catalog();
        registry = new ReplicaRegistry(arquivoLog);
        hub = new PubSubHub(Wire.PORTO, arquivoLog);
        replicationManager = new ReplicationManager(hub, registry, catalog, arquivoLog);
        chunkManager.setReplicationManager(replicationManager);
        desafios = new Desafios();
        chunkManager.setDesafios(desafios);
        recovery = new Recovery(hub, registry, catalog, arquivoLog, replicationManager.getPedidos(), masterKey);
        recovery.setDesafios(desafios);
        reconciler = new Reconciler(hub, registry, catalog, replicationManager, arquivoLog, desafios, recovery, masterKey);
        comandos = new Comandos(this);

        hub.start();
        Set<String> registadas = hub.getReplicasRegistadas();
        // as réplicas conhecidas contam como vivas até MORTA_MS sem notícias (evita reparar tudo no arranque)
        registry.preRegistar(registadas, System.currentTimeMillis());

        if (recuperacaoTotal) {
            System.out.println("catalogo.txt nao existe: a iniciar a recuperacao total a partir das replicas...");
            recovery.recuperarTudo(registadas, reconciler);
        }
        reconciler.iniciar();
        // PID para terminar o processo "sem lhe dar oportunidade de reagir" (taskkill /F /PID <pid> no Windows)
        System.out.println("PID do lider: " + ProcessHandle.current().pid());
        System.out.println("Lider pronto: hub no porto " + Wire.PORTO + ", R=" + Wire.r() + ", W="
                + Wire.acksNecessarios(Wire.r()) + (Wire.FALHA != 0 ? ", FALHA " + Wire.FALHA + " ATIVA" : ""));
    }

    @Override
    public void close() {
        try { reconciler.close(); } catch (Exception ignored) { }
        try { chunkManager.close(); } catch (Exception ignored) { }
        try { replicationManager.close(); } catch (Exception ignored) { }
        try { registry.close(); } catch (Exception ignored) { }
        try { hub.stop(1000); } catch (Exception ignored) { }
        try { arquivoLog.close(); } catch (Exception ignored) { }
    }
}
