package tpf;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

public class ReplicaService implements AutoCloseable {

    private static final String PREFIXO_ASSINATURA = "tpf-registo|";

    private final String id;
    private final URI hubUri;
    private final long quotaBytes;
    private final Path dataDir;
    private final Path eventosPath;
    private final PrivateKey privateKey;
    private final String publicKeyB64;

    private volatile String tokenInicial;
    private volatile boolean running = true;

    private final Object storageLock = new Object();
    private final Object envioLock = new Object();
    private long versaoManifesto = 0;
    private static final String MANIFESTO = "manifesto";
    private final Object eventosLock = new Object();
    private long usados;

    private final HttpClient httpClient;
    private final ScheduledExecutorService hbScheduler;
    private volatile ScheduledFuture<?> hbTask;
    private volatile WebSocket activeSocket;

    public ReplicaService(String id, String url, long quotaBytes, String tokenInicial)
            throws IOException, GeneralSecurityException {
        this(id, url, quotaBytes, tokenInicial, Paths.get("dados-" + id), Paths.get("eventos-" + id + ".txt"));
    }

    public ReplicaService(String id, String url, long quotaBytes, String tokenInicial, Path dataDir, Path eventosPath)
            throws IOException, GeneralSecurityException {
        this.id = id;
        this.hubUri = URI.create(url);
        this.quotaBytes = quotaBytes;
        this.tokenInicial = (tokenInicial != null && !tokenInicial.isBlank()) ? tokenInicial.trim() : null;
        this.dataDir = dataDir;
        this.eventosPath = eventosPath;

        Files.createDirectories(dataDir);
        KeyPair kp = carregarOuGerarChaves();
        this.privateKey = kp.getPrivate();
        this.publicKeyB64 = Base64.getEncoder().encodeToString(kp.getPublic().getEncoded());
        this.usados = calcularUsadosDisco();
        this.versaoManifesto = lerVersaoManifesto();

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
        this.hbScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "replica-hb-" + id);
            t.setDaemon(true);
            return t;
        });
    }

    public static void main(String[] args) {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(1);
        }
        String id = args[0];
        String url = args[1];
        long quotaBytes;
        try {
            quotaBytes = Long.parseLong(args[2]);
            if (quotaBytes < 0) {
                throw new NumberFormatException("quota negativa");
            }
        } catch (NumberFormatException e) {
            System.err.println("quotaBytes invalido: " + args[2]);
            System.exit(1);
            return;
        }
        String token = (args.length == 4) ? args[3] : null;

        try (ReplicaService service = new ReplicaService(id, url, quotaBytes, token)) {
            Runtime.getRuntime().addShutdownHook(new Thread(service::close));
            System.out.println("PID da replica " + id + ": " + ProcessHandle.current().pid());
            service.registarEvento("ARRANQUE", "quota=" + quotaBytes + ",usados=" + service.getUsados()
                    + ",manifesto=" + service.versaoManifesto + ",url=" + url);
            service.executarLoopReligacao();
        } catch (Exception e) {
            System.err.println("Erro fatal na replica " + id + ": " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }

    public void executarLoopReligacao() {
        long backoffMs = Wire.BACKOFF_MIN_MS;
        while (running) {
            CountDownLatch disconnectedLatch = new CountDownLatch(1);
            boolean[] autenticadaComSucesso = new boolean[]{false};

            try {
                WebSocket ws = httpClient.newWebSocketBuilder()
                        .buildAsync(hubUri, new ReplicaListener(disconnectedLatch, autenticadaComSucesso))
                        .join();
                this.activeSocket = ws;

                // Enviar OLA (1.º registo com chave+token, ou religação só com id)
                if (tokenInicial != null) {
                    enviar(ws, "OLA;" + id + ";" + publicKeyB64 + ";" + tokenInicial);
                } else {
                    enviar(ws, "OLA;" + id);
                }

                // Esperar até a ligação cair
                disconnectedLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                registarEvento("ERRO", "Falha de ligacao: " + e.getMessage());
            } finally {
                pararHeartbeat();
                activeSocket = null;
            }

            if (!running) {
                break;
            }

            if (autenticadaComSucesso[0]) {
                // Reset ao backoff após ligação bem-sucedida
                backoffMs = Wire.BACKOFF_MIN_MS;
                registarEvento("DESLIGADO", "Ligacao ao lider encerrada");
            }

            registarEvento("RELIGAR " + backoffMs, "A aguardar " + backoffMs + " ms para religar");
            try {
                Thread.sleep(backoffMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            backoffMs = Math.min(backoffMs * 2, Wire.BACKOFF_MAX_MS);
        }
    }

    private final class ReplicaListener implements WebSocket.Listener {
        private final CountDownLatch disconnectedLatch;
        private final boolean[] autenticadaComSucesso;
        private final StringBuilder textBuffer = new StringBuilder();

        ReplicaListener(CountDownLatch disconnectedLatch, boolean[] autenticadaComSucesso) {
            this.disconnectedLatch = disconnectedLatch;
            this.autenticadaComSucesso = autenticadaComSucesso;
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            textBuffer.append(data);
            if (last) {
                String mensagem = textBuffer.toString();
                textBuffer.setLength(0);
                processarMensagemHub(webSocket, mensagem, autenticadaComSucesso);
            }
            webSocket.request(1);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            disconnectedLatch.countDown();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            registarEvento("ERRO", "WebSocket erro: " + error.getMessage());
            disconnectedLatch.countDown();
        }
    }

    private void processarMensagemHub(WebSocket ws, String mensagem, boolean[] autenticadaComSucesso) {
        if (mensagem == null || mensagem.isBlank()) {
            return;
        }
        String[] head = mensagem.split(";", 2);
        String comando = head[0];

        switch (comando) {
            case "DESAFIO" -> {
                if (head.length < 2) {
                    registarEvento("ERRO", "DESAFIO malformado");
                    return;
                }
                String nonceB64 = head[1].trim();
                try {
                    String assinaturaB64 = assinarDesafio(id, nonceB64);
                    enviar(ws, "PROVA;" + id + ";" + assinaturaB64);
                } catch (GeneralSecurityException e) {
                    registarEvento("ERRO", "Falha ao assinar DESAFIO: " + e.getMessage());
                }
            }
            case "OK" -> {
                // Autenticação concluída: limpar token de 1.º registo para futuras religações
                tokenInicial = null;
                autenticadaComSucesso[0] = true;
                registarEvento("LIGADO", "Autenticada como " + id + " em " + hubUri);

                // Subscrever tópicos permitidos
                enviar(ws, "SUB;tpf-r-" + id);
                enviar(ws, "SUB;tpf-ctl");

                // Enviar inventário atual e iniciar heartbeats
                enviarInventario(ws, "0");
                iniciarHeartbeat(ws);
            }
            case "STORE" -> processarStore(ws, mensagem);
            // E2-04
            case "FETCH" -> processarFetch(ws, mensagem);
            case "DELETE" -> processarDelete(mensagem);
            case "MANIFESTO" -> processarManifesto(mensagem);
            case "MANIFESTO?" -> processarPedidoManifesto(ws);
            case "INVENTARIO?" -> {
                String[] p = mensagem.split(";", -1);
                enviarInventario(ws, p.length > 1 ? p[1].trim() : "0");
            }
            case "POSSE?" -> processarPosse(ws, mensagem);
            default -> registarEvento("ERRO", "Mensagem desconhecida do hub: " + comando);
        }
    }

    private void processarStore(WebSocket ws, String mensagem) {
        // Formato: STORE;<chunkId>;<hdrB64>;<binB64>
        String[] partes = mensagem.split(";", 4);
        if (partes.length != 4) {
            registarEvento("ERRO", "STORE malformado");
            return;
        }
        String chunkId = partes[1].trim();
        String hdrB64 = partes[2].trim();
        String binB64 = partes[3].trim();

        synchronized (storageLock) {
            Path binPath = dataDir.resolve(chunkId + ".bin");
            Path hdrPath = dataDir.resolve(chunkId + ".hdr");

            // Idempotência: se o chunk já existe em disco, responder ACK sem reescrever
            if (Files.exists(binPath) && Files.exists(hdrPath)) {
                enviarAck(ws, chunkId, chunkId);
                return;
            }

            byte[] hdrBytes;
            byte[] binBytes;
            try {
                hdrBytes = Base64.getDecoder().decode(hdrB64);
                binBytes = Base64.getDecoder().decode(binB64);
            } catch (IllegalArgumentException e) {
                registarEvento("ERRO", "Base64 invalido no STORE de " + chunkId);
                return;
            }

            // 1. Verificar quota
            if (usados + binBytes.length > quotaBytes) {
                registarEvento("QUOTA", "chunkId=" + chunkId + ",tamanho=" + binBytes.length
                        + ",usados=" + usados + ",quota=" + quotaBytes);
                return;
            }

            // 2. Verificar integridade SHA-256 do .bin
            String sha256;
            try {
                sha256 = sha256Hex(binBytes);
            } catch (GeneralSecurityException e) {
                registarEvento("ERRO", "Erro ao calcular SHA-256: " + e.getMessage());
                return;
            }
            if (!sha256.equalsIgnoreCase(chunkId)) {
                registarEvento("ERRO", "SHA-256 invalido para " + chunkId + " (calculado=" + sha256 + ")");
                return;
            }

            // Falha 3: ACK antes de gravar, e a réplica termina logo a seguir (o chunk nunca chega ao disco)
            if (Wire.FALHA == 3) {
                enviarAck(ws, chunkId, sha256);
                registarEvento("FALHA3", "ACK enviado antes de gravar " + chunkId + "; a terminar");
                Runtime.getRuntime().halt(9);
            }

            // 3. Escrever .bin e .hdr atomicamente (tmp + ATOMIC_MOVE)
            try {
                gravarAtomico(binPath, binBytes);
                gravarAtomico(hdrPath, hdrBytes);
                usados += binBytes.length;
                registarEvento("STORE", "chunkId=" + chunkId + ",tamanho=" + binBytes.length + ",usados=" + usados);
            } catch (IOException e) {
                registarEvento("ERRO", "Falha ao gravar chunk " + chunkId + ": " + e.getMessage());
                return;
            }

            // 4. Só depois de gravar atomicamente envia ACK
            // (-Dtpf.teste.atrasoAckMs=<ms> simula uma rede ou um disco lentos nos ensaios da Falha 1)
            long atraso = Long.getLong("tpf.teste.atrasoAckMs", 0L);
            if (atraso > 0) {
                hbScheduler.schedule(() -> enviarAck(ws, chunkId, sha256), atraso, TimeUnit.MILLISECONDS);
                return;
            }
            enviarAck(ws, chunkId, sha256);
        }
    }

    private void enviarAck(WebSocket ws, String chunkId, String sha256) {
        // Propriedades opcionais apenas para simular as Experiências 8 e 9 do enunciado
        String idNoAck = System.getProperty("tpf.teste.ackIdFalso", id);
        String hashNoAck = Boolean.getBoolean("tpf.teste.ackHashErrado")
                ? "0000000000000000000000000000000000000000000000000000000000000000"
                : sha256;
        enviar(ws, "PUB;tpf-lider;ACK;" + idNoAck + ";" + chunkId + ";" + hashNoAck);
    }

    /** E2-04: INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,... (pedido "0" = espontâneo) */
    private void enviarInventario(WebSocket ws, String pedido) {
        List<String> ids;
        try {
            ids = getChunksLocais();
        } catch (IOException e) {
            registarEvento("ERRO", "Falha ao listar inventario: " + e.getMessage());
            ids = List.of();
        }
        enviar(ws, "PUB;tpf-lider;INVENTARIO;" + id + ";" + pedido + ";" + ids.size() + ";" + String.join(",", ids));
    }

    // ================================================================ E2-04

    /** FETCH;<pedido>;<chunkId> -> DATA. A réplica não verifica o que devolve: é o líder quem verifica. */
    private void processarFetch(WebSocket ws, String mensagem) {
        String[] p = mensagem.split(";", -1);
        if (p.length != 3 || !chunkIdValido(p[2].trim())) {
            registarEvento("ERRO", "FETCH malformado");
            return;
        }
        String pedido = p[1].trim();
        String chunkId = p[2].trim();
        byte[] bin;
        String[] hdr;
        synchronized (storageLock) {
            Path binPath = dataDir.resolve(chunkId + ".bin");
            Path hdrPath = dataDir.resolve(chunkId + ".hdr");
            if (!Files.exists(binPath) || !Files.exists(hdrPath)) {
                registarEvento("FETCH", "chunkId=" + chunkId + ",inexistente");
                return; // sem resposta: o líder passa à réplica seguinte
            }
            try {
                bin = Files.readAllBytes(binPath);
                hdr = Files.readString(hdrPath, StandardCharsets.UTF_8).trim().split(";");
            } catch (IOException e) {
                registarEvento("ERRO", "Falha ao ler " + chunkId + ": " + e.getMessage());
                return;
            }
        }
        if (hdr.length != 3) {
            registarEvento("ERRO", "Cabecalho invalido em " + chunkId);
            return;
        }
        registarEvento("FETCH", "chunkId=" + chunkId + ",pedido=" + pedido);
        // DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
        enviar(ws, "PUB;tpf-lider;DATA;" + id + ";" + pedido + ";" + chunkId + ";" + hdr[0] + ";" + hdr[1] + ";"
                + hdr[2] + ";" + Base64.getEncoder().encodeToString(bin));
    }

    /** DELETE;<chunkId>: apaga .bin e .hdr e atualiza o espaço usado. */
    private void processarDelete(String mensagem) {
        String[] p = mensagem.split(";", -1);
        if (p.length != 2 || !chunkIdValido(p[1].trim())) {
            registarEvento("ERRO", "DELETE malformado");
            return;
        }
        String chunkId = p[1].trim();
        synchronized (storageLock) {
            Path binPath = dataDir.resolve(chunkId + ".bin");
            Path hdrPath = dataDir.resolve(chunkId + ".hdr");
            try {
                long tamanho = Files.exists(binPath) ? Files.size(binPath) : 0;
                boolean existia = Files.deleteIfExists(binPath);
                Files.deleteIfExists(hdrPath);
                if (existia) {
                    usados = Math.max(0, usados - tamanho);
                }
                registarEvento("REMOVIDO", "chunkId=" + chunkId + ",tamanho=" + tamanho + ",usados=" + usados);
            } catch (IOException e) {
                registarEvento("ERRO", "Falha ao apagar " + chunkId + ": " + e.getMessage());
            }
        }
    }

    /**
     * MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados> vindo do líder:
     * guarda-o em manifesto.bin (e o cabeçalho em manifesto.hdr) só se a versão for superior,
     * de forma atómica. A réplica não o consegue ler: é um chunk cifrado como os outros.
     */
    private void processarManifesto(String mensagem) {
        String[] p = mensagem.split(";", -1);
        if (p.length != 7) {
            registarEvento("ERRO", "MANIFESTO malformado");
            return;
        }
        long versao;
        byte[] dados;
        try {
            versao = Long.parseLong(p[1].trim());
            dados = Base64.getDecoder().decode(p[6].trim());
            if (!sha256Hex(dados).equalsIgnoreCase(p[2].trim())) {
                registarEvento("ERRO", "MANIFESTO v" + versao + " com hash diferente do chunkId");
                return;
            }
        } catch (Exception e) {
            registarEvento("ERRO", "MANIFESTO invalido: " + e.getMessage());
            return;
        }
        synchronized (storageLock) {
            if (versao <= versaoManifesto) {
                return;
            }
            try {
                // primeiro o .bin, depois o .hdr: o .hdr (com a versão) só aparece com o .bin já completo
                gravarAtomico(dataDir.resolve(MANIFESTO + ".bin"), dados);
                String hdr = versao + ";" + p[2].trim() + ";" + p[3].trim() + ";" + p[4].trim() + ";" + p[5].trim();
                gravarAtomico(dataDir.resolve(MANIFESTO + ".hdr"), hdr.getBytes(StandardCharsets.UTF_8));
                versaoManifesto = versao;
                registarEvento("MANIFESTO", "versao=" + versao + ",tamanho=" + dados.length);
            } catch (IOException e) {
                registarEvento("ERRO", "Falha ao gravar manifesto: " + e.getMessage());
            }
        }
    }

    /** MANIFESTO? -> responde com o manifesto guardado (se existir), no mesmo formato. */
    private void processarPedidoManifesto(WebSocket ws) {
        String resposta;
        synchronized (storageLock) {
            Path bin = dataDir.resolve(MANIFESTO + ".bin");
            Path hdr = dataDir.resolve(MANIFESTO + ".hdr");
            if (!Files.exists(bin) || !Files.exists(hdr)) {
                registarEvento("MANIFESTO?", "sem manifesto");
                return;
            }
            try {
                String[] h = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";");
                byte[] dados = Files.readAllBytes(bin);
                resposta = "PUB;tpf-lider;MANIFESTO;" + h[0] + ";" + h[1] + ";" + h[2] + ";" + h[3] + ";" + h[4] + ";"
                        + Base64.getEncoder().encodeToString(dados);
                registarEvento("MANIFESTO?", "enviada versao=" + h[0]);
            } catch (Exception e) {
                registarEvento("ERRO", "Falha ao ler manifesto: " + e.getMessage());
                return;
            }
        }
        enviar(ws, resposta);
    }

    /** POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce> -> POSSE com SHA-256(nonce || bytes). */
    private void processarPosse(WebSocket ws, String mensagem) {
        String[] p = mensagem.split(";", -1);
        if (p.length != 6 || !chunkIdValido(p[2].trim())) {
            registarEvento("ERRO", "POSSE? malformado");
            return;
        }
        String pedido = p[1].trim();
        String chunkId = p[2].trim();
        String resposta;
        try {
            int inicio = Integer.parseInt(p[3].trim());
            int comprimento = Integer.parseInt(p[4].trim());
            byte[] nonce = Base64.getDecoder().decode(p[5].trim());
            byte[] bin;
            synchronized (storageLock) {
                Path binPath = dataDir.resolve(chunkId + ".bin");
                if (!Files.exists(binPath)) {
                    registarEvento("POSSE?", "chunkId=" + chunkId + ",inexistente");
                    return; // sem resposta: o líder regista POSSE_FALHOU ao fim do prazo
                }
                bin = Files.readAllBytes(binPath);
            }
            if (inicio < 0 || comprimento < 0 || inicio + comprimento > bin.length) {
                registarEvento("POSSE?", "chunkId=" + chunkId + ",intervalo fora do ficheiro");
                return;
            }
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(nonce);
            md.update(bin, inicio, comprimento);
            resposta = java.util.HexFormat.of().formatHex(md.digest());
        } catch (Exception e) {
            registarEvento("ERRO", "POSSE? invalido: " + e.getMessage());
            return;
        }
        registarEvento("POSSE", "chunkId=" + chunkId + ",pedido=" + pedido);
        enviar(ws, "PUB;tpf-lider;POSSE;" + id + ";" + pedido + ";" + resposta);
    }

    /**
     * O cliente java.net.http.WebSocket não aceita um envio enquanto o anterior não terminou;
     * a thread dos heartbeats e a das mensagens enviam em paralelo, por isso os envios são
     * serializados aqui e cada um espera pela conclusão.
     */
    private void enviar(WebSocket ws, String msg) {
        synchronized (envioLock) {
            try {
                ws.sendText(msg, true).join();
            } catch (Exception e) {
                registarEvento("ERRO", "Falha ao enviar: " + e.getMessage());
            }
        }
    }

    private static boolean chunkIdValido(String chunkId) {
        return chunkId.matches("[0-9a-fA-F]{64}");
    }

    private long lerVersaoManifesto() {
        try {
            Path hdr = dataDir.resolve(MANIFESTO + ".hdr");
            if (Files.exists(hdr)) {
                return Long.parseLong(Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";")[0]);
            }
        } catch (Exception ignored) { }
        return 0;
    }

    private void iniciarHeartbeat(WebSocket ws) {
        pararHeartbeat();
        Runnable enviarHb = () -> {
            long u;
            long v;
            synchronized (storageLock) {
                u = usados;
                v = versaoManifesto;
            }
            // E2-04: HB;<id>;<usados>;<quota>;<versaoManifesto>
            enviar(ws, "PUB;tpf-lider;HB;" + id + ";" + u + ";" + quotaBytes + ";" + v);
        };
        hbTask = hbScheduler.scheduleAtFixedRate(enviarHb, 0, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private void pararHeartbeat() {
        ScheduledFuture<?> task = hbTask;
        if (task != null) {
            task.cancel(false);
            hbTask = null;
        }
    }

    private String assinarDesafio(String replicaId, String nonceB64) throws GeneralSecurityException {
        byte[] dados = (PREFIXO_ASSINATURA + replicaId + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
        Signature sig = Signature.getInstance("Ed25519");
        sig.initSign(privateKey);
        sig.update(dados);
        return Base64.getEncoder().encodeToString(sig.sign());
    }

    private KeyPair carregarOuGerarChaves() throws IOException, GeneralSecurityException {
        Path privPath = dataDir.resolve("replica.key");
        Path pubPath = dataDir.resolve("replica.pub");

        if (Files.exists(privPath) && Files.exists(pubPath)) {
            byte[] privBytes = Files.readAllBytes(privPath);
            byte[] pubBytes = Files.readAllBytes(pubPath);
            KeyFactory kf = KeyFactory.getInstance("Ed25519");
            PrivateKey priv = kf.generatePrivate(new PKCS8EncodedKeySpec(privBytes));
            PublicKey pub = kf.generatePublic(new X509EncodedKeySpec(pubBytes));
            return new KeyPair(pub, priv);
        }

        KeyPairGenerator kpg = KeyPairGenerator.getInstance("Ed25519");
        KeyPair kp = kpg.generateKeyPair();
        gravarAtomico(privPath, kp.getPrivate().getEncoded());
        aplicarPermissoesSoDono(privPath);
        gravarAtomico(pubPath, kp.getPublic().getEncoded());
        aplicarPermissoesSoDono(pubPath);
        return kp;
    }

    private static void aplicarPermissoesSoDono(Path path) {
        try {
            Set<PosixFilePermission> perms = EnumSet.of(
                    PosixFilePermission.OWNER_READ,
                    PosixFilePermission.OWNER_WRITE);
            Files.setPosixFilePermissions(path, perms);
        } catch (UnsupportedOperationException | IOException e) {
            // Fallback em Windows (sistemas sem POSIX)
            File f = path.toFile();
            f.setReadable(false, false);
            f.setReadable(true, true);
            f.setWritable(false, false);
            f.setWritable(true, true);
            f.setExecutable(false, false);
        }
    }

    private long calcularUsadosDisco() throws IOException {
        long total = 0;
        try (Stream<Path> stream = Files.list(dataDir)) {
            for (Path p : stream.toList()) {
                String nome = p.getFileName().toString();
                if (Files.isRegularFile(p) && nome.endsWith(".bin") && chunkIdValido(nome.substring(0, nome.length() - 4))) {
                    total += Files.size(p);
                }
            }
        }
        return total;
    }

    private static void gravarAtomico(Path destino, byte[] bytes) throws IOException {
        Path tmp = destino.resolveSibling(destino.getFileName().toString() + ".tmp");
        Files.write(tmp, bytes);
        Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    public static String sha256Hex(byte[] dados) throws GeneralSecurityException {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] digest = md.digest(dados);
        StringBuilder sb = new StringBuilder(digest.length * 2);
        for (byte b : digest) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    void registarEvento(String evento, String detalhe) {
        long instante = System.currentTimeMillis();
        String linha = instante + ";" + evento + ";" + detalhe + System.lineSeparator();
        System.out.println("[" + id + "] " + evento + ": " + detalhe);
        synchronized (eventosLock) {
            try {
                Files.writeString(eventosPath, linha, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (IOException e) {
                System.err.println("Erro ao gravar eventos em " + eventosPath + ": " + e.getMessage());
            }
        }
    }

    public long getUsados() {
        synchronized (storageLock) {
            return usados;
        }
    }

    public List<String> getChunksLocais() throws IOException {
        List<String> res = new ArrayList<>();
        synchronized (storageLock) {
            try (Stream<Path> stream = Files.list(dataDir)) {
                stream.filter(Files::isRegularFile)
                        .map(p -> p.getFileName().toString())
                        .filter(name -> name.endsWith(".bin"))
                        .map(name -> name.substring(0, name.length() - 4))
                        .filter(ReplicaService::chunkIdValido)
                        .sorted()
                        .forEach(res::add);
            }
        }
        return Collections.unmodifiableList(res);
    }

    @Override
    public void close() {
        running = false;
        pararHeartbeat();
        WebSocket ws = activeSocket;
        if (ws != null) {
            try {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "Encerramento");
            } catch (Exception ignored) { }
        }
        hbScheduler.shutdownNow();
    }
}
