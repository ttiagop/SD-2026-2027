package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

public class PubSubHub extends WebSocketServer {

    public static final String DEFAULT_REPLICAS_FILE = "replicas.txt";
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";
    public static final String PREFIXO_REPLICA = "tpf-r-";
    public static final String PREFIXO_ASSINATURA = "tpf-registo|";

    public enum EstadoLigacao {
        NOVA,
        DESAFIADA,
        AUTENTICADA
    }

    private static final class Sessao {
        volatile EstadoLigacao estado = EstadoLigacao.NOVA;
        volatile String replicaId;
        String nonceB64;
        PublicKey chavePublicaPendente;
        String chavePublicaPendenteB64;
        String tokenPendente;
    }

    private final Path replicasPath;
    private final ArquivoLog arquivoLog;
    private final SecureRandom secureRandom = new SecureRandom();
    private final Object authLock = new Object();

    // Estruturas mínimas pedidas pelo enunciado
    private final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    private final Map<String, Long> tokens = new ConcurrentHashMap<>();

    private final Map<WebSocket, Sessao> sessoes = new ConcurrentHashMap<>();
    private final Map<String, PublicKey> chavesPublicas = new LinkedHashMap<>();
    private final Map<String, String> chavesPublicasB64 = new LinkedHashMap<>();

    private volatile BiConsumer<String, String> onLiderMessage;

    public PubSubHub(int porto, ArquivoLog arquivoLog) throws IOException {
        this(porto, Paths.get(DEFAULT_REPLICAS_FILE), arquivoLog);
    }

    public PubSubHub(int porto, Path replicasPath, ArquivoLog arquivoLog) throws IOException {
        super(new InetSocketAddress(porto));
        setReuseAddr(true);
        this.replicasPath = replicasPath;
        this.arquivoLog = arquivoLog;
        carregarReplicas();
    }

    public void setOnLiderMessage(BiConsumer<String, String> onLiderMessage) {
        this.onLiderMessage = onLiderMessage;
    }

    public String gerarToken() {
        byte[] bytes = new byte[24];
        secureRandom.nextBytes(bytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        tokens.put(token, System.currentTimeMillis());
        return token;
    }

    void definirTimestampTokenParaTeste(String token, long timestampMs) {
        tokens.put(token, timestampMs);
    }

    public void publish(String topico, String mensagem) {
        Set<WebSocket> assinantes = subscricoes.get(topico);
        if (assinantes == null || assinantes.isEmpty()) {
            return;
        }
        for (WebSocket conn : assinantes) {
            if (conn != null && conn.isOpen()) {
                try {
                    conn.send(mensagem);
                } catch (Exception e) {
                    registarErro("Falha ao enviar para topico=" + topico + ": " + e.getMessage());
                }
            }
        }
    }

    public boolean removerReplica(String id) throws IOException {
        boolean removida;
        synchronized (authLock) {
            removida = chavesPublicas.remove(id) != null;
            chavesPublicasB64.remove(id);
            if (removida) {
                gravarReplicasAtomico();
            }
        }

        // Fechar ligações ativas dessa réplica
        for (Map.Entry<WebSocket, Sessao> entry : sessoes.entrySet()) {
            Sessao s = entry.getValue();
            if (id.equals(s.replicaId)) {
                WebSocket conn = entry.getKey();
                limparLigacao(conn);
                if (conn.isOpen()) {
                    conn.close(1008, "Replica removida");
                }
            }
        }
        return removida;
    }

    /** E2-04: identidades das ligações já autenticadas (para a recuperação total esperar por elas). */
    public Set<String> getReplicasAutenticadas() {
        Set<String> ids = new java.util.TreeSet<>();
        for (Sessao s : sessoes.values()) {
            if (s.estado == EstadoLigacao.AUTENTICADA && s.replicaId != null) {
                ids.add(s.replicaId);
            }
        }
        return ids;
    }

    public Set<String> getReplicasRegistadas() {
        synchronized (authLock) {
            return Collections.unmodifiableSet(Set.copyOf(chavesPublicas.keySet()));
        }
    }

    @Override
    public void onStart() {
        System.out.println("PubSubHub WebSocket pronto no porto " + getPort() + ".");
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        sessoes.put(conn, new Sessao());
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        limparLigacao(conn);
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        String origem = (conn != null && conn.getRemoteSocketAddress() != null)
                ? conn.getRemoteSocketAddress().toString()
                : "servidor";
        registarErro("WebSocket erro (" + origem + "): " + ex.getMessage());
    }

    @Override
    public void onMessage(WebSocket conn, String message) {
        if (message == null || message.isBlank()) {
            desligarComErro(conn, "Mensagem vazia");
            return;
        }

        Sessao sessao = sessoes.get(conn);
        if (sessao == null) {
            desligarComErro(conn, "Sessao inexistente");
            return;
        }

        synchronized (sessao) {
            String[] head = message.split(";", 2);
            String comando = head[0];

            switch (comando) {
                case "OLA" -> processarOla(conn, sessao, message);
                case "PROVA" -> processarProva(conn, sessao, message);
                case "SUB" -> processarSub(conn, sessao, message);
                case "PUB" -> processarPub(conn, sessao, message);
                default -> desligarComErro(conn, "Comando desconhecido: " + comando);
            }
        }
    }

    private void processarOla(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.NOVA) {
            desligarComErro(conn, "OLA fora de ordem (estado=" + sessao.estado + ")");
            return;
        }

        String[] partes = message.split(";", -1);
        if (partes.length != 2 && partes.length != 4) {
            desligarComErro(conn, "Formato OLA invalido");
            return;
        }

        String id = partes[1].trim();
        if (!idValido(id)) {
            desligarComErro(conn, "ID de replica invalido: " + id);
            return;
        }

        if (partes.length == 4) {
            // 1.º registo: OLA;<id>;<chavePublicaB64>;<token>
            String chaveB64 = partes[2].trim();
            String token = partes[3].trim();

            PublicKey chavePublica;
            try {
                chavePublica = decodificarChavePublica(chaveB64);
            } catch (Exception e) {
                desligarComErro(conn, "Chave publica invalida no OLA para " + id);
                return;
            }

            synchronized (authLock) {
                if (chavesPublicas.containsKey(id)) {
                    desligarComErro(conn, "OLA de 1.o registo recusado: id ja registado (" + id + ")");
                    return;
                }
                if (!tokenValido(token)) {
                    desligarComErro(conn, "Token invalido ou expirado no OLA para " + id);
                    return;
                }
            }

            String nonceB64 = gerarNonceB64();
            sessao.replicaId = id;
            sessao.nonceB64 = nonceB64;
            sessao.chavePublicaPendente = chavePublica;
            sessao.chavePublicaPendenteB64 = chaveB64;
            sessao.tokenPendente = token;
            sessao.estado = EstadoLigacao.DESAFIADA;
            conn.send("DESAFIO;" + nonceB64);
        } else {
            // Ligações seguintes: OLA;<id>
            PublicKey chaveRegistada;
            synchronized (authLock) {
                chaveRegistada = chavesPublicas.get(id);
            }
            if (chaveRegistada == null) {
                desligarComErro(conn, "Replica nao registada: " + id);
                return;
            }

            String nonceB64 = gerarNonceB64();
            sessao.replicaId = id;
            sessao.nonceB64 = nonceB64;
            sessao.chavePublicaPendente = chaveRegistada;
            sessao.chavePublicaPendenteB64 = null;
            sessao.tokenPendente = null;
            sessao.estado = EstadoLigacao.DESAFIADA;
            conn.send("DESAFIO;" + nonceB64);
        }
    }

    private void processarProva(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.DESAFIADA) {
            desligarComErro(conn, "PROVA fora de ordem (estado=" + sessao.estado + ")");
            return;
        }

        // O nonce é descartado após uma única tentativa
        String nonceEsperado = sessao.nonceB64;
        sessao.nonceB64 = null;

        String[] partes = message.split(";", -1);
        if (partes.length != 3) {
            desligarComErro(conn, "Formato PROVA invalido");
            return;
        }

        String id = partes[1].trim();
        String assinaturaB64 = partes[2].trim();

        if (!id.equals(sessao.replicaId)) {
            desligarComErro(conn, "ID na PROVA (" + id + ") diferente do OLA (" + sessao.replicaId + ")");
            return;
        }

        if (nonceEsperado == null || !verificarProva(id, nonceEsperado, assinaturaB64, sessao.chavePublicaPendente)) {
            desligarComErro(conn, "Assinatura PROVA invalida para " + id);
            return;
        }

        if (sessao.tokenPendente != null) {
            // 1.º registo: consumir token e persistir em replicas.txt APENAS após PROVA válida
            synchronized (authLock) {
                if (chavesPublicas.containsKey(id)) {
                    desligarComErro(conn, "Conflito de registo: id ja existe (" + id + ")");
                    return;
                }
                if (!tokenValido(sessao.tokenPendente)) {
                    desligarComErro(conn, "Token expirado ou ja consumido na PROVA para " + id);
                    return;
                }
                tokens.remove(sessao.tokenPendente);
                chavesPublicas.put(id, sessao.chavePublicaPendente);
                chavesPublicasB64.put(id, sessao.chavePublicaPendenteB64);
                try {
                    gravarReplicasAtomico();
                } catch (IOException e) {
                    chavesPublicas.remove(id);
                    chavesPublicasB64.remove(id);
                    desligarComErro(conn, "Falha ao gravar replicas.txt: " + e.getMessage());
                    return;
                }
            }
            sessao.tokenPendente = null;
            sessao.chavePublicaPendenteB64 = null;
        }

        sessao.estado = EstadoLigacao.AUTENTICADA;
        conn.send("OK;" + id);
    }

    private void processarSub(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.AUTENTICADA) {
            desligarComErro(conn, "SUB antes da autenticacao");
            return;
        }

        String[] partes = message.split(";", -1);
        if (partes.length != 2) {
            desligarComErro(conn, "Formato SUB invalido");
            return;
        }

        String topico = partes[1].trim();
        String topicoProprio = PREFIXO_REPLICA + sessao.replicaId;
        if (!topico.equals(topicoProprio) && !topico.equals(TOPICO_CTL)) {
            desligarComErro(conn, "SUB nao autorizado de " + sessao.replicaId + " em " + topico);
            return;
        }

        subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet()).add(conn);
    }

    private void processarPub(WebSocket conn, Sessao sessao, String message) {
        if (sessao.estado != EstadoLigacao.AUTENTICADA) {
            desligarComErro(conn, "PUB antes da autenticacao");
            return;
        }

        String[] partes = message.split(";", 3);
        if (partes.length != 3) {
            desligarComErro(conn, "Formato PUB invalido");
            return;
        }

        String topico = partes[1].trim();
        String payload = partes[2];

        if (!topico.equals(TOPICO_LIDER)) {
            desligarComErro(conn, "PUB nao autorizado de " + sessao.replicaId + " em " + topico);
            return;
        }

        BiConsumer<String, String> handler = onLiderMessage;
        if (handler != null) {
            handler.accept(sessao.replicaId, payload);
        }
    }

    public boolean verificarProva(String id, String nonceB64, String assinaturaB64, PublicKey chavePublica) {
        if (id == null || nonceB64 == null || assinaturaB64 == null || chavePublica == null) {
            return false;
        }
        try {
            byte[] dados = (PREFIXO_ASSINATURA + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
            byte[] assinatura = Base64.getDecoder().decode(assinaturaB64);
            Signature sig = Signature.getInstance("Ed25519");
            sig.initVerify(chavePublica);
            sig.update(dados);
            return sig.verify(assinatura);
        } catch (IllegalArgumentException | GeneralSecurityException e) {
            return false;
        }
    }

    private boolean tokenValido(String token) {
        Long criadoEm = tokens.get(token);
        if (criadoEm == null) {
            return false;
        }
        long agora = System.currentTimeMillis();
        if (agora - criadoEm > Wire.TOKEN_VALIDADE_MS) {
            tokens.remove(token);
            return false;
        }
        return true;
    }

    private String gerarNonceB64() {
        byte[] nonce = new byte[32];
        secureRandom.nextBytes(nonce);
        return Base64.getEncoder().encodeToString(nonce);
    }

    private static PublicKey decodificarChavePublica(String chaveB64) throws GeneralSecurityException {
        byte[] encoded = Base64.getDecoder().decode(chaveB64);
        KeyFactory kf = KeyFactory.getInstance("Ed25519");
        return kf.generatePublic(new X509EncodedKeySpec(encoded));
    }

    private static boolean idValido(String id) {
        return !id.isBlank() && !id.contains(";") && !id.contains("|") && !id.contains(",") && !id.contains(" ");
    }

    private void carregarReplicas() throws IOException {
        if (!Files.exists(replicasPath)) {
            return;
        }
        List<String> linhas = Files.readAllLines(replicasPath, StandardCharsets.UTF_8);
        synchronized (authLock) {
            for (String linha : linhas) {
                if (linha.isBlank()) {
                    continue;
                }
                String[] partes = linha.split(";", 2);
                if (partes.length != 2) {
                    continue;
                }
                String id = partes[0].trim();
                String chaveB64 = partes[1].trim();
                try {
                    PublicKey pk = decodificarChavePublica(chaveB64);
                    chavesPublicas.put(id, pk);
                    chavesPublicasB64.put(id, chaveB64);
                } catch (Exception e) {
                    registarErro("Linha invalida em replicas.txt para " + id + ": " + e.getMessage());
                }
            }
        }
    }

    private void gravarReplicasAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> entry : chavesPublicasB64.entrySet()) {
            sb.append(entry.getKey()).append(';').append(entry.getValue()).append(System.lineSeparator());
        }
        Path parent = replicasPath.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = replicasPath.resolveSibling(replicasPath.getFileName().toString() + ".tmp");
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
        Files.move(tmp, replicasPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private void limparLigacao(WebSocket conn) {
        if (conn == null) {
            return;
        }
        sessoes.remove(conn);
        for (Set<WebSocket> assinantes : subscricoes.values()) {
            assinantes.remove(conn);
        }
    }

    private void desligarComErro(WebSocket conn, String motivo) {
        registarErro(motivo);
        limparLigacao(conn);
        if (conn != null && conn.isOpen()) {
            conn.close(1008, motivo);
        }
    }

    private void registarErro(String detalhe) {
        System.err.println("[PubSubHub ERRO] " + detalhe);
        if (arquivoLog != null) {
            arquivoLog.registarEvento("ERRO", detalhe);
        }
    }
}
