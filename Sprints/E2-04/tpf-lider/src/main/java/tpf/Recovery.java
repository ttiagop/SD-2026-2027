package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * E2-04: recuperação a partir das réplicas.
 * <ul>
 *   <li>recuperar(de, ate): com o líder a funcionar, lê um intervalo de LSN pedindo os chunks às
 *       réplicas (sem ler selados/ nem registos.log), verificando o hash antes de decifrar;</li>
 *   <li>recuperarTudo(): o líder arranca só com master.key e replicas.txt e reconstrói catalogo.txt
 *       e registos.log a partir dos manifestos e inventários das réplicas.</li>
 * </ul>
 */
public class Recovery {

    /** Um chunk obtido de uma réplica, já verificado; registos é null se não foi decifrado. */
    public record Obtido(String replica, ChunkCrypto.SealedResult sealed, List<Registo> registos) { }

    public record Resultado(List<Registo> registos, Set<String> replicasUsadas,
                            List<String> integridade, List<String> lsnEmFalta) {
        public String resumo() {
            StringBuilder sb = new StringBuilder();
            sb.append(registos.size()).append(" registos");
            sb.append(" | réplicas usadas: ").append(replicasUsadas.isEmpty() ? "-" : String.join(", ", replicasUsadas));
            sb.append(" | falhas de integridade: ").append(integridade.isEmpty() ? "0" : String.join(", ", integridade));
            if (!lsnEmFalta.isEmpty()) {
                sb.append(" | LSN em falta: ").append(String.join(", ", lsnEmFalta));
            }
            return sb.toString();
        }
    }

    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final ArquivoLog arquivoLog;
    private final Pedidos pedidos;
    private final byte[] masterKey;
    private volatile Desafios desafios;

    public Recovery(PubSubHub hub, ReplicaRegistry registry, Catalog catalog, ArquivoLog arquivoLog,
                    Pedidos pedidos, byte[] masterKey) {
        this.hub = hub;
        this.registry = registry;
        this.catalog = catalog;
        this.arquivoLog = arquivoLog;
        this.pedidos = pedidos;
        this.masterKey = masterKey;
    }

    public void setDesafios(Desafios desafios) {
        this.desafios = desafios;
    }

    // ================================================================== FETCH

    /** Envia FETCH a uma réplica e espera DATA até ACK_TIMEOUT_MS; null se não responder. */
    private String[] fetch(String replica, String chunkId) {
        String pedido = pedidos.novo();
        CompletableFuture<String[]> resposta = new CompletableFuture<>();
        pedidos.registar(pedido, (rep, campos) -> {
            if (rep.equals(replica) && campos[3].trim().equals(chunkId)) {
                resposta.complete(campos);
            }
        });
        try {
            hub.publish(PubSubHub.PREFIXO_REPLICA + replica, "FETCH;" + pedido + ";" + chunkId);
            return resposta.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (Exception e) {
            return null;
        } finally {
            pedidos.remover(pedido); // uma DATA atrasada é descartada
        }
    }

    /**
     * Pede o chunk às réplicas indicadas, pela ordem do tempo de resposta dos últimos heartbeats.
     * Verifica SHA-256(dados) = chunkId ANTES de decifrar; se decifrar=true, abre-o também
     * (versão de chave, aad e tag GCM). Uma cópia que falhe gera INTEGRIDADE, é retirada do
     * catálogo e apagada na réplica (o reconciliador repõe-na); passa-se à réplica seguinte.
     * Sem resposta, passa-se à seguinte sem registar INTEGRIDADE.
     */
    public Obtido pedirChunk(String chunkId, Collection<String> candidatas, boolean decifrar) {
        return pedirChunk(chunkId, candidatas, decifrar, null);
    }

    private Obtido pedirChunk(String chunkId, Collection<String> candidatas, boolean decifrar, List<String> integridade) {
        for (String replica : registry.ordenarPorResposta(candidatas)) {
            String[] d = fetch(replica, chunkId);
            if (d == null) {
                continue;
            }
            // DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
            ChunkCrypto.SealedResult s;
            try {
                Base64.Decoder b64 = Base64.getDecoder();
                s = new ChunkCrypto.SealedResult(chunkId, b64.decode(d[7].trim()), Integer.parseInt(d[4].trim()),
                        b64.decode(d[5].trim()), b64.decode(d[6].trim()));
            } catch (RuntimeException e) {
                falhaIntegridade(chunkId, replica, "formato", integridade);
                continue;
            }
            // 1. hash antes de decifrar: deteta bytes alterados ou trocados, sem gastar a decifra
            if (!ChunkCrypto.computeSha256Hex(s.ciphertext()).equalsIgnoreCase(chunkId)) {
                falhaIntegridade(chunkId, replica, "hash", integridade);
                continue;
            }
            if (!decifrar) {
                return new Obtido(replica, s, null);
            }
            // 2. autenticação: versão de chave, aad (salt, nonce) e tag GCM
            try {
                byte[] claro = ChunkCrypto.open(chunkId, s.ciphertext(), s.keyVersion(), s.salt(), s.nonce(), masterKey);
                return new Obtido(replica, s, Chunk.deserialize(claro));
            } catch (Exception e) {
                falhaIntegridade(chunkId, replica, "autenticacao", integridade);
            }
        }
        return null;
    }

    private void falhaIntegridade(String chunkId, String replica, String motivo, List<String> integridade) {
        evento("INTEGRIDADE", chunkId + ";" + replica + ";" + motivo);
        if (integridade != null) {
            integridade.add(replica + "(" + chunkId.substring(0, 8) + ")");
        }
        try {
            catalog.removerReplica(chunkId, replica);
        } catch (IOException ignored) { }
        hub.publish(PubSubHub.PREFIXO_REPLICA + replica, "DELETE;" + chunkId);
        evento("REMOVIDO", chunkId + ";" + replica + ";integridade");
    }

    // ================================================================== recuperação parcial

    /** /recuperar <de> <ate>: só a partir das réplicas; devolve os registos ordenados por LSN. */
    public Resultado recuperar(long lsnDe, long lsnAte) {
        TreeMap<Long, Registo> porLsn = new TreeMap<>();
        Set<String> usadas = new LinkedHashSet<>();
        List<String> integridade = new ArrayList<>();
        List<String> emFalta = new ArrayList<>();
        for (Catalog.EntradaCatalogo e : catalog.chunksEntre(lsnDe, lsnAte)) {
            Obtido o = pedirChunk(e.getChunkId(), e.getReplicas(), true, integridade);
            if (o == null) {
                emFalta.add(e.getLsnDe() + "-" + e.getLsnAte());
                evento("ERRO", "recuperar sem copia valida de " + e.getChunkId() + " (LSN " + e.getLsnDe() + "-" + e.getLsnAte() + ")");
                continue;
            }
            usadas.add(o.replica());
            for (Registo r : o.registos()) {
                if (r.getLsn() >= lsnDe && r.getLsn() <= lsnAte) {
                    porLsn.put(r.getLsn(), r);
                }
            }
        }
        evento("RECUPERAR", lsnDe + ";" + lsnAte + ";" + porLsn.size() + ";replicas=" + String.join(",", usadas)
                + ";integridade=" + integridade.size());
        return new Resultado(new ArrayList<>(porLsn.values()), usadas, integridade, emFalta);
    }

    // ================================================================== recuperação total

    /** Deve correr no arranque quando master.key existe e catalogo.txt não (o disco do líder perdeu-se). */
    public static boolean precisaRecuperacaoTotal(Path masterKey, Path catalogo, Path replicas) {
        return Files.exists(masterKey) && !Files.exists(catalogo) && Files.exists(replicas);
    }

    public long recuperarTudo(Set<String> registadas, ReconcilerVersao versao) throws IOException {
        long t0 = System.currentTimeMillis();
        evento("RECUPERACAO_INICIO", "replicas=" + String.join(",", registadas));

        // 1. esperar que as réplicas de replicas.txt se liguem (voltam a ligar-se com espera exponencial até 30 s)
        long limite = t0 + Long.getLong("tpf.esperaLigacoes", 35000L);
        while (System.currentTimeMillis() < limite && !hub.getReplicasAutenticadas().containsAll(registadas)) {
            dormir(500);
        }
        evento("RECUPERACAO_LIGADAS", String.join(",", hub.getReplicasAutenticadas()));

        // 2. MANIFESTO? em tpf-ctl; recolhe durante ESPERA_MANIFESTO_MS (repete o pedido para quem se ligar depois)
        Map<String, String[]> manifestos = Collections.synchronizedMap(new LinkedHashMap<>());
        pedidos.setTratadorManifesto((rep, campos) -> manifestos.putIfAbsent(rep, campos));
        String pedidoM = pedidos.novo();
        long fimM = System.currentTimeMillis() + Wire.ESPERA_MANIFESTO_MS;
        while (System.currentTimeMillis() < fimM) {
            hub.publish(PubSubHub.TOPICO_CTL, "MANIFESTO?;" + pedidoM);
            dormir(Math.min(2000, Math.max(1, fimM - System.currentTimeMillis())));
        }
        pedidos.setTratadorManifesto(null);

        // 3. abrir cada manifesto com a master key; aceitar a versão mais alta que autentica
        Catalog.ManifestoLido escolhido = null;
        String origem = null;
        long maiorVersaoVista = 0;
        List<Map.Entry<String, String[]>> recebidos;
        synchronized (manifestos) {
            recebidos = new ArrayList<>(manifestos.entrySet());
        }
        for (Map.Entry<String, String[]> m : recebidos) {
            String rep = m.getKey();
            String[] c = m.getValue(); // MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
            Catalog.ManifestoLido lido;
            try {
                long versaoAnunciada = Long.parseLong(c[1].trim());
                String chunkId = c[2].trim();
                Base64.Decoder b64 = Base64.getDecoder();
                byte[] dados = b64.decode(c[6].trim());
                if (!ChunkCrypto.computeSha256Hex(dados).equalsIgnoreCase(chunkId)) { // hash antes de decifrar
                    evento("INTEGRIDADE", "manifesto;" + rep + ";hash");
                    continue;
                }
                byte[] claro = ChunkCrypto.open(chunkId, dados, Integer.parseInt(c[3].trim()),
                        b64.decode(c[4].trim()), b64.decode(c[5].trim()), masterKey);
                lido = Catalog.deManifesto(claro);
                if (lido.versao() != versaoAnunciada) {
                    // a versão do campo não é autenticada; a que conta é a que está dentro do texto cifrado
                    evento("MANIFESTO_IGNORADO", rep + ";versao anunciada " + versaoAnunciada + " != " + lido.versao());
                    continue;
                }
            } catch (Exception e) {
                evento("MANIFESTO_IGNORADO", rep + ";nao autentica (" + e.getClass().getSimpleName() + ")");
                continue;
            }
            maiorVersaoVista = Math.max(maiorVersaoVista, lido.versao());
            evento("MANIFESTO_RECEBIDO", rep + ";v" + lido.versao() + ";chunks=" + lido.entradas().size());
            if (Wire.falha(5)) {
                if (escolhido == null) { // Falha 5: aceita o primeiro manifesto recebido
                    escolhido = lido;
                    origem = rep;
                }
            } else if (escolhido == null || lido.versao() > escolhido.versao()) {
                escolhido = lido;
                origem = rep;
            }
        }
        if (escolhido != null) {
            for (Map.Entry<String, String[]> m : recebidos) {
                if (!m.getKey().equals(origem)) {
                    long v = Long.parseLong(m.getValue()[1].trim());
                    evento(v < escolhido.versao() ? "MANIFESTO_IGNORADO" : "MANIFESTO_IGUAL",
                            m.getKey() + ";v" + v + " (escolhida v" + escolhido.versao() + ")");
                }
            }
            evento("MANIFESTO_ESCOLHIDO", "v" + escolhido.versao() + ";" + origem + ";chunks=" + escolhido.entradas().size());
            catalog.substituirTudo(escolhido.entradas());
        } else {
            evento("ERRO", "nenhum manifesto valido; o catalogo parte vazio");
            catalog.substituirTudo(List.of());
        }

        // 4. INVENTARIO? para incorporar o que mudou depois dessa versão
        Map<String, Set<String>> inventarios = new ConcurrentHashMap<>();
        String pedidoI = pedidos.novo();
        pedidos.registar(pedidoI, (rep, campos) -> {
            Set<String> ids = new HashSet<>();
            if (!campos[4].isBlank()) {
                for (String id : campos[4].split(",")) {
                    if (!id.isBlank()) {
                        ids.add(id.trim());
                    }
                }
            }
            inventarios.putIfAbsent(rep, ids);
        });
        long fimI = System.currentTimeMillis() + Math.max(4000L, Wire.ACK_TIMEOUT_MS);
        while (System.currentTimeMillis() < fimI) {
            hub.publish(PubSubHub.TOPICO_CTL, "INVENTARIO?;" + pedidoI);
            dormir(Math.min(2000, Math.max(1, fimI - System.currentTimeMillis())));
        }
        pedidos.remover(pedidoI);

        Map<String, Set<String>> desconhecidos = new TreeMap<>();
        for (Map.Entry<String, Set<String>> inv : inventarios.entrySet()) {
            int emFalta = 0;
            for (Catalog.EntradaCatalogo e : catalog.todas()) {
                if (e.getReplicas().contains(inv.getKey()) && !inv.getValue().contains(e.getChunkId())) {
                    emFalta++; // o manifesto atribuía-lhe o chunk, mas a réplica já não o tem
                }
            }
            if (emFalta > 0) {
                evento("INVENTARIO_FALTA", inv.getKey() + ";" + emFalta);
            }
            catalog.definirReplicasPorInventario(inv.getKey(), inv.getValue());
            for (String id : inv.getValue()) {
                if (!catalog.contem(id)) {
                    desconhecidos.computeIfAbsent(id, k -> new LinkedHashSet<>()).add(inv.getKey());
                }
            }
            evento("INVENTARIO_RECUPERACAO", inv.getKey() + ";chunks=" + inv.getValue().size());
        }
        // Chunks selados depois da versão do manifesto: só entram se autenticarem com a master key.
        // (Uma réplica não consegue fabricar um chunk que autentique; um lixo qualquer é ignorado
        //  e será apagado pelo reconciliador como chunk desconhecido.)
        for (Map.Entry<String, Set<String>> d : desconhecidos.entrySet()) {
            Obtido o = pedirChunk(d.getKey(), d.getValue(), true, null);
            if (o == null || o.registos().isEmpty()) {
                continue;
            }
            long de = o.registos().get(0).getLsn();
            long ate = o.registos().get(o.registos().size() - 1).getLsn();
            Catalog.EstadoChunk est = d.getValue().size() >= Wire.acksNecessarios(Wire.r())
                    ? Catalog.EstadoChunk.DURAVEL : Catalog.EstadoChunk.SELADO;
            catalog.adicionarEntrada(d.getKey(), de, ate, o.sealed().ciphertext().length, d.getValue(), est);
            evento("CHUNK_POSTERIOR", d.getKey() + ";LSN " + de + "-" + ate + ";" + String.join(",", d.getValue()));
        }

        // 5. obter todos os chunks e 6. reescrever registos.log
        TreeMap<Long, Registo> porLsn = new TreeMap<>();
        for (Catalog.EntradaCatalogo e : catalog.todas()) {
            Obtido o = pedirChunk(e.getChunkId(), e.getReplicas(), true, null);
            if (o == null) {
                evento("ERRO", "sem copia valida de " + e.getChunkId() + " (LSN " + e.getLsnDe() + "-" + e.getLsnAte() + ")");
                continue;
            }
            for (Registo r : o.registos()) {
                porLsn.put(r.getLsn(), r);
            }
            Desafios ds = desafios;
            if (ds != null) {
                ds.gerar(e.getChunkId(), o.sealed().ciphertext()); // desafios.txt também se perdeu
            }
        }
        arquivoLog.substituirLog(new ArrayList<>(porLsn.values()));
        catalog.gravarAtomico();
        long de = porLsn.isEmpty() ? 0 : porLsn.firstKey();
        long ate = porLsn.isEmpty() ? 0 : porLsn.lastKey();
        // a versão seguinte tem de ser superior à mais alta vista (com a Falha 5, uma implementação
        // ingénua parte da versão do manifesto que aceitou, e as réplicas recusam os manifestos seguintes)
        long base = Wire.falha(5) ? (escolhido == null ? 0 : escolhido.versao())
                : Math.max(maiorVersaoVista, escolhido == null ? 0 : escolhido.versao());
        versao.definirVersaoMinima(base);
        evento("RECUPERADO", de + ";" + ate + ";" + porLsn.size());
        System.out.println("Recuperacao total concluida em " + (System.currentTimeMillis() - t0) + " ms: LSN "
                + de + ".." + ate + " (" + porLsn.size() + " registos). Proximo LSN: " + (arquivoLog.getLastLsn() + 1));
        return porLsn.size();
    }

    /** Só para não depender da classe Reconciler (que ainda não existe quando a recuperação corre). */
    public interface ReconcilerVersao {
        void definirVersaoMinima(long versao);
    }

    private static void dormir(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void evento(String evento, String detalhe) {
        System.out.println("[Recovery] " + evento + " " + detalhe);
        if (arquivoLog != null) {
            arquivoLog.registarEvento(evento, detalhe);
        }
    }
}
