package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SprintE203Test {

    // ===== Helpers para cliente WebSocket nos testes =====

    private static final class TestWsClient implements WebSocket.Listener {
        final BlockingQueue<String> recebidas = new LinkedBlockingQueue<>();
        final CountDownLatch fechada = new CountDownLatch(1);
        final StringBuilder buffer = new StringBuilder();
        WebSocket ws;

        static TestWsClient ligar(int porto) {
            TestWsClient client = new TestWsClient();
            client.ws = HttpClient.newHttpClient()
                    .newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + porto), client)
                    .join();
            return client;
        }

        void enviar(String msg) {
            ws.sendText(msg, true).join();
        }

        String esperarMensagem(long timeoutMs) throws InterruptedException {
            return recebidas.poll(timeoutMs, TimeUnit.MILLISECONDS);
        }

        boolean esperarFecho(long timeoutMs) throws InterruptedException {
            return fechada.await(timeoutMs, TimeUnit.MILLISECONDS);
        }

        void fechar() {
            try {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "fim").join();
            } catch (Exception ignored) { }
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                recebidas.offer(buffer.toString());
                buffer.setLength(0);
            }
            webSocket.request(1);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            fechada.countDown();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            fechada.countDown();
        }
    }

    private static int portoLivre() throws Exception {
        try (ServerSocket ss = new ServerSocket(0)) {
            return ss.getLocalPort();
        }
    }

    private static KeyPair gerarChavesEd25519() throws Exception {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    private static String assinar(String id, String nonceB64, PrivateKey priv) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(priv);
        s.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(s.sign());
    }

    private static TestWsClient autenticarPrimeiraVez(int porto, String id, KeyPair kp, String token) throws Exception {
        TestWsClient c = TestWsClient.ligar(porto);
        String pubB64 = Base64.getEncoder().encodeToString(kp.getPublic().getEncoded());
        c.enviar("OLA;" + id + ";" + pubB64 + ";" + token);
        String desafio = c.esperarMensagem(2000);
        assertNotNull(desafio, "Devia receber DESAFIO");
        assertTrue(desafio.startsWith("DESAFIO;"));
        String nonceB64 = desafio.substring("DESAFIO;".length());
        c.enviar("PROVA;" + id + ";" + assinar(id, nonceB64, kp.getPrivate()));
        String ok = c.esperarMensagem(2000);
        assertEquals("OK;" + id, ok);
        return c;
    }

    // ===== Experiência 1 & Critérios 1, 2, 3: Autenticação, Tokens e Autorização de Tópicos =====

    @Test
    void experiencia1_registoAutenticacaoERecusas(@TempDir Path tempDir) throws Exception {
        int porto = portoLivre();
        Path replicasFile = tempDir.resolve("replicas.txt");
        try (ArquivoLog log = new ArquivoLog(tempDir.resolve("registos.log"), tempDir.resolve("eventos.txt"))) {
            PubSubHub hub = new PubSubHub(porto, replicasFile, log);
            hub.start();
            Thread.sleep(250);
            try {
                // 1. Registo válido com token
                KeyPair kp1 = gerarChavesEd25519();
                String token1 = hub.gerarToken();
                TestWsClient r1 = autenticarPrimeiraVez(porto, "r1", kp1, token1);
                assertTrue(Files.exists(replicasFile));
                assertTrue(Files.readString(replicasFile).contains("r1;"));
                r1.fechar();

                // 2. Reutilizar o mesmo token deve ser recusado
                KeyPair kp2 = gerarChavesEd25519();
                TestWsClient reuso = TestWsClient.ligar(porto);
                reuso.enviar("OLA;r2;" + Base64.getEncoder().encodeToString(kp2.getPublic().getEncoded()) + ";" + token1);
                assertTrue(reuso.esperarFecho(2000), "Token reutilizado deve desligar o cliente");
                assertFalse(Files.readString(replicasFile).contains("r2;"));

                // 3. Token expirado (> 10 min) deve ser recusado
                String tokenExpirado = hub.gerarToken();
                hub.definirTimestampTokenParaTeste(tokenExpirado, System.currentTimeMillis() - Wire.TOKEN_VALIDADE_MS - 1000);
                TestWsClient exp = TestWsClient.ligar(porto);
                exp.enviar("OLA;r2;" + Base64.getEncoder().encodeToString(kp2.getPublic().getEncoded()) + ";" + tokenExpirado);
                assertTrue(exp.esperarFecho(2000), "Token expirado deve desligar o cliente");

                // 4. PROVA assinada com outra chave no 1.º registo não regista nem consome
                String tokenValido = hub.gerarToken();
                KeyPair outraChave = gerarChavesEd25519();
                TestWsClient provaMa = TestWsClient.ligar(porto);
                provaMa.enviar("OLA;r3;" + Base64.getEncoder().encodeToString(kp2.getPublic().getEncoded()) + ";" + tokenValido);
                String desafio3 = provaMa.esperarMensagem(2000);
                assertNotNull(desafio3);
                String nonce3 = desafio3.substring("DESAFIO;".length());
                provaMa.enviar("PROVA;r3;" + assinar("r3", nonce3, outraChave.getPrivate()));
                assertTrue(provaMa.esperarFecho(2000), "PROVA com outra chave deve ser recusada");
                assertFalse(Files.readString(replicasFile).contains("r3;"));

                // 5. Religação apenas com OLA;<id> + desafio-resposta; repetir PROVA antiga falha
                TestWsClient r1Religa = TestWsClient.ligar(porto);
                r1Religa.enviar("OLA;r1");
                String desafioReliga = r1Religa.esperarMensagem(2000);
                assertNotNull(desafioReliga);
                String nonceReliga = desafioReliga.substring("DESAFIO;".length());
                String provaValidaReliga = assinar("r1", nonceReliga, kp1.getPrivate());
                r1Religa.enviar("PROVA;r1;" + provaValidaReliga);
                assertEquals("OK;r1", r1Religa.esperarMensagem(2000));

                // Tentar SUB no tópico de outra réplica (tpf-r-r2) desliga o cliente
                r1Religa.enviar("SUB;tpf-r-r2");
                assertTrue(r1Religa.esperarFecho(2000), "SUB em tpf-r-<outra> deve desligar cliente");

                // Repetir PROVA da ligação anterior numa nova ligação deve falhar
                TestWsClient replay = TestWsClient.ligar(porto);
                replay.enviar("OLA;r1");
                assertNotNull(replay.esperarMensagem(2000));
                replay.enviar("PROVA;r1;" + provaValidaReliga);
                assertTrue(replay.esperarFecho(2000), "Replay de PROVA anterior deve ser recusado");

                // Mensagem SUB antes de autenticar desliga o cliente
                TestWsClient foraDeOrdem = TestWsClient.ligar(porto);
                foraDeOrdem.enviar("SUB;tpf-ctl");
                assertTrue(foraDeOrdem.esperarFecho(2000), "SUB antes de PROVA deve desligar cliente");
            } finally {
                hub.stop(1000);
            }
        }
    }

    // ===== Experiência 2 & Critério 5: Transições VIVA -> SUSPEITA -> MORTA -> VIVA =====

    @Test
    void experiencia2_estadosHeartbeat(@TempDir Path tempDir) throws Exception {
        try (ArquivoLog log = new ArquivoLog(tempDir.resolve("registos.log"), tempDir.resolve("eventos.txt"));
             ReplicaRegistry registry = new ReplicaRegistry(log, false)) {

            long t0 = 10_000L;
            registry.onHeartbeat("r1", 0, 8_000_000, t0);
            assertEquals(HeartbeatMonitor.EstadoReplica.VIVA, registry.getReplica("r1").estado());

            registry.atualizarEstados(t0 + Wire.SUSPEITA_MS);
            assertEquals(HeartbeatMonitor.EstadoReplica.SUSPEITA, registry.getReplica("r1").estado());

            registry.atualizarEstados(t0 + Wire.MORTA_MS);
            assertEquals(HeartbeatMonitor.EstadoReplica.MORTA, registry.getReplica("r1").estado());

            // Regresso a VIVA quando volta a enviar HB
            registry.onHeartbeat("r1", 1024, 8_000_000, t0 + Wire.MORTA_MS + 2000);
            assertEquals(HeartbeatMonitor.EstadoReplica.VIVA, registry.getReplica("r1").estado());

            String eventos = Files.readString(tempDir.resolve("eventos.txt"));
            assertTrue(eventos.contains("r1 VIVA -> SUSPEITA"));
            assertTrue(eventos.contains("r1 SUSPEITA -> MORTA"));
            assertTrue(eventos.contains("r1 MORTA -> VIVA"));
        }
    }

    // ===== Experiência 5 & Critério 7: Rendezvous Hashing determinístico e distribuição (α=1, 0, 2) =====

    @Test
    void experiencia5_distribuicaoPlacementEDeterminismo() {
        long mb = 1024L * 1024L;
        List<Placement.Candidato> replicas = List.of(
                new Placement.Candidato("r8", 8 * mb),
                new Placement.Candidato("r2", 2 * mb),
                new Placement.Candidato("r4", 4 * mb),
                new Placement.Candidato("r6", 6 * mb)
        );

        // Determinismo
        List<String> primeira = Placement.choose("chunk-deterministico", 65536, 3, replicas, Collections.emptySet());
        List<String> segunda = Placement.choose("chunk-deterministico", 65536, 3, replicas, Collections.emptySet());
        assertEquals(primeira, segunda);

        int n = 10_000;
        Map<String, Double> distAlfa1 = medirDistribuicao(replicas, n, 1.0);
        Map<String, Double> distAlfa0 = medirDistribuicao(replicas, n, 0.0);
        Map<String, Double> distAlfa2 = medirDistribuicao(replicas, n, 2.0);

        System.out.printf("Exp5 alfa=1.0 -> r8=%.2f%%, r2=%.2f%%, r4=%.2f%%, r6=%.2f%%%n",
                distAlfa1.get("r8") * 100, distAlfa1.get("r2") * 100, distAlfa1.get("r4") * 100, distAlfa1.get("r6") * 100);
        System.out.printf("Exp5 alfa=0.0 -> r8=%.2f%%, r2=%.2f%%, r4=%.2f%%, r6=%.2f%%%n",
                distAlfa0.get("r8") * 100, distAlfa0.get("r2") * 100, distAlfa0.get("r4") * 100, distAlfa0.get("r6") * 100);
        System.out.printf("Exp5 alfa=2.0 -> r8=%.2f%%, r2=%.2f%%, r4=%.2f%%, r6=%.2f%%%n",
                distAlfa2.get("r8") * 100, distAlfa2.get("r2") * 100, distAlfa2.get("r4") * 100, distAlfa2.get("r6") * 100);

        // alfa = 1.0 -> esperado: r8 ~ 40%, r2 ~ 10%
        assertEquals(0.40, distAlfa1.get("r8"), 0.03);
        assertEquals(0.10, distAlfa1.get("r2"), 0.02);

        // alfa = 0.0 -> esperado: ~25% uniforme
        assertEquals(0.25, distAlfa0.get("r8"), 0.03);
        assertEquals(0.25, distAlfa0.get("r2"), 0.03);

        // alfa = 2.0 -> esperado: r8 ~ 64/120 = 53.3%, r2 ~ 4/120 = 3.3%
        assertEquals(64.0 / 120.0, distAlfa2.get("r8"), 0.03);
        assertEquals(4.0 / 120.0, distAlfa2.get("r2"), 0.02);
    }

    private static Map<String, Double> medirDistribuicao(List<Placement.Candidato> replicas, int n, double alfa) {
        Map<String, Integer> contagens = new HashMap<>();
        for (int i = 0; i < n; i++) {
            List<String> escolhida = Placement.choose("chunk-" + i, 65536, 1, replicas, Collections.emptySet(), alfa, Wire.MARGEM_BYTES);
            contagens.merge(escolhida.get(0), 1, Integer::sum);
        }
        Map<String, Double> fracoes = new HashMap<>();
        for (Placement.Candidato c : replicas) {
            fracoes.put(c.id(), contagens.getOrDefault(c.id(), 0) / (double) n);
        }
        return fracoes;
    }

    // ===== Critério 6: Atomicidade de reserveAndChoose sob concorrência =====

    @Test
    void criterio6_reserveAndChooseAtomicaConcorrente(@TempDir Path tempDir) throws Exception {
        try (ArquivoLog log = new ArquivoLog(tempDir.resolve("registos.log"), tempDir.resolve("eventos.txt"));
             ReplicaRegistry registry = new ReplicaRegistry(log, false)) {

            long tamanhoChunk = 65_536L;
            // Espaço para exatamente 2 chunks respeitando MARGEM_BYTES (65536): 2*65536 + 65536 = 196608
            long quota = 2 * tamanhoChunk + Wire.MARGEM_BYTES;
            registry.onHeartbeat("r1", 0, quota);

            int numThreads = 10;
            ExecutorService pool = Executors.newFixedThreadPool(numThreads);
            CountDownLatch startGate = new CountDownLatch(1);
            List<Future<List<String>>> futures = new ArrayList<>();

            for (int i = 0; i < numThreads; i++) {
                final String cid = "chunk-conc-" + i;
                futures.add(pool.submit(() -> {
                    startGate.await();
                    return registry.reserveAndChoose(cid, tamanhoChunk, 1, Collections.emptySet());
                }));
            }
            startGate.countDown();

            int escolhidas = 0;
            for (Future<List<String>> f : futures) {
                escolhidas += f.get(5, TimeUnit.SECONDS).size();
            }
            pool.shutdownNow();

            assertEquals(2, escolhidas, "Apenas 2 chunks podiam caber respeitando a margem");
            assertEquals(Wire.MARGEM_BYTES, registry.getReplica("r1").livreEfetivo());

            // Confirmar 1 reserva não deve aumentar o espaço livre efetivo
            registry.confirmarReserva("r1", tamanhoChunk);
            assertEquals(Wire.MARGEM_BYTES, registry.getReplica("r1").livreEfetivo());
            assertEquals(tamanhoChunk, registry.getReplica("r1").usados());
            assertEquals(tamanhoChunk, registry.getReplica("r1").reservados());
        }
    }

    // ===== Experiências 6, 8, 9 & Critérios 8, 9, 10: Escrita replicada, falhas de ACK, rondas e Catalog =====

    @Test
    void experiencias6_8_9_escritaReplicadaRondasECatalogo(@TempDir Path tempDir) throws Exception {
        int porto = portoLivre();
        Path replicasFile = tempDir.resolve("replicas.txt");
        Path catalogoFile = tempDir.resolve("catalogo.txt");
        byte[] masterKey = MasterKey.carregarOuGerar(tempDir.resolve("master.key"));

        try (ArquivoLog log = new ArquivoLog(tempDir.resolve("registos.log"), tempDir.resolve("eventos.txt"));
             ReplicaRegistry registry = new ReplicaRegistry(log, false)) {

            Catalog catalog = new Catalog(catalogoFile);
            PubSubHub hub = new PubSubHub(porto, replicasFile, log);
            ReplicationManager rm = new ReplicationManager(hub, registry, catalog, log, 3);
            hub.start();
            Thread.sleep(250);

            try {
                // Registar e ligar 4 réplicas (r1, r2, r3, r4)
                Map<String, TestWsClient> clientes = new HashMap<>();
                for (String id : List.of("r1", "r2", "r3", "r4")) {
                    KeyPair kp = gerarChavesEd25519();
                    String tok = hub.gerarToken();
                    TestWsClient c = autenticarPrimeiraVez(porto, id, kp, tok);
                    c.enviar("SUB;tpf-r-" + id);
                    c.enviar("SUB;tpf-ctl");
                    c.enviar("PUB;tpf-lider;HB;" + id + ";0;10485760");
                    clientes.put(id, c);
                }
                Thread.sleep(250);

                // Selar um chunk real
                byte[] padded = Chunk.serialize(List.of(new Registo(1, System.currentTimeMillis(), "alice", "arquivo", "ola mundo")));
                ChunkCrypto.SealedResult sealed = ChunkCrypto.seal(padded, masterKey);
                String chunkId = sealed.chunkId();

                // Iniciar replicação (ronda 1 escolhe 3 das 4 réplicas)
                rm.replicarChunk(chunkId, 1, 1, sealed);

                List<String> escolhidasR1 = new ArrayList<>();
                for (Map.Entry<String, TestWsClient> e : clientes.entrySet()) {
                    String msg = e.getValue().esperarMensagem(1500);
                    if (msg != null && msg.startsWith("STORE;" + chunkId + ";")) {
                        escolhidasR1.add(e.getKey());
                    }
                }
                assertEquals(3, escolhidasR1.size(), "Ronda 1 devia enviar STORE a 3 réplicas distintas");

                String boa1 = escolhidasR1.get(0);
                String boa2 = escolhidasR1.get(1);
                String ma = escolhidasR1.get(2);
                Set<String> todas = new HashSet<>(List.of("r1", "r2", "r3", "r4"));
                todas.removeAll(escolhidasR1);
                String quarta = todas.iterator().next();

                // Experiência 9: réplica envia ACK com id de outra réplica -> rejeitado
                clientes.get(boa1).enviar("PUB;tpf-lider;ACK;" + boa2 + ";" + chunkId + ";" + chunkId);
                Thread.sleep(150);
                assertTrue(catalog.copias(chunkId).isEmpty(), "ACK com id falso deve ser rejeitado");

                // Experiência 8: 1 réplica envia hash errado -> rejeitado; outras 2 enviam ACK válido -> DURAVEL (2/3)
                clientes.get(ma).enviar("PUB;tpf-lider;ACK;" + ma + ";" + chunkId + ";hash-errado");
                clientes.get(boa1).enviar("PUB;tpf-lider;ACK;" + boa1 + ";" + chunkId + ";" + chunkId);
                Thread.sleep(150);
                // Com apenas 1 ACK válido continua SELADO
                assertEquals(Catalog.EstadoChunk.SELADO, catalog.getEntrada(chunkId).getEstado());

                clientes.get(boa2).enviar("PUB;tpf-lider;ACK;" + boa2 + ";" + chunkId + ";" + chunkId);
                Thread.sleep(200);
                assertEquals(Catalog.EstadoChunk.DURAVEL, catalog.getEntrada(chunkId).getEstado());
                assertEquals(2, catalog.copias(chunkId).size());
                assertEquals(1, catalog.resumo(3).totalSubreplicados());

                // Esperar ACK_TIMEOUT_MS (4s) para a ronda 2 enviar STORE à 4.ª réplica
                String storeRonda2 = clientes.get(quarta).esperarMensagem(Wire.ACK_TIMEOUT_MS + 2000);
                assertNotNull(storeRonda2, "Ronda 2 devia enviar STORE à 4.ª réplica");
                assertTrue(storeRonda2.startsWith("STORE;" + chunkId + ";"));

                clientes.get(quarta).enviar("PUB;tpf-lider;ACK;" + quarta + ";" + chunkId + ";" + chunkId);
                Thread.sleep(200);
                assertEquals(3, catalog.copias(chunkId).size());
                assertEquals(0, catalog.resumo(3).totalSubreplicados());

                // Critério 10: Catalog sobrevive a reinício do líder
                Catalog recarregado = new Catalog(catalogoFile);
                Catalog.EntradaCatalogo entrada = recarregado.getEntrada(chunkId);
                assertNotNull(entrada);
                assertEquals(Catalog.EstadoChunk.DURAVEL, entrada.getEstado());
                assertEquals(Set.of(boa1, boa2, quarta), entrada.getReplicas());

                for (TestWsClient c : clientes.values()) {
                    c.fechar();
                }
            } finally {
                rm.close();
                hub.stop(1000);
            }
        }
    }
}
