package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * E2-04: desafios de posse pré-calculados.
 *
 * No momento da selagem, o líder ainda tem os bytes cifrados do chunk. Escolhe DESAFIOS_POR_CHUNK
 * intervalos aleatórios de DESAFIO_BYTES e, para cada um, um nonce aleatório; guarda a resposta
 * esperada SHA-256(nonce || bytes) em desafios.txt. Mais tarde, para verificar uma réplica, basta
 * enviar o intervalo e o nonce e comparar a resposta: o líder não precisa de voltar a ter o chunk.
 * Cada desafio só se usa uma vez (os usados ficam em desafios-usados.txt): uma resposta já vista
 * podia ser guardada e repetida por uma réplica que entretanto apagou os bytes.
 */
public class Desafios {

    public record Desafio(String chunkId, int inicio, int comprimento, String nonceB64, String esperado) {
        String chave() {
            return chunkId + ";" + inicio + ";" + nonceB64;
        }

        String toLine() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64 + ";" + esperado;
        }

        static Desafio fromLine(String linha) {
            String[] p = linha.split(";", -1);
            return new Desafio(p[0], Integer.parseInt(p[1]), Integer.parseInt(p[2]), p[3], p[4]);
        }
    }

    public static final String DESAFIOS_FILE = "desafios.txt";
    public static final String USADOS_FILE = "desafios-usados.txt";

    private final Path desafiosPath;
    private final Path usadosPath;
    private final SecureRandom rng = new SecureRandom();
    private final Map<String, List<Desafio>> porChunk = new LinkedHashMap<>();
    private final Set<String> usados = new HashSet<>();

    public Desafios() throws IOException {
        this(Paths.get(DESAFIOS_FILE), Paths.get(USADOS_FILE));
    }

    public Desafios(Path desafiosPath, Path usadosPath) throws IOException {
        this.desafiosPath = desafiosPath;
        this.usadosPath = usadosPath;
        if (Files.exists(desafiosPath)) {
            for (String l : Files.readAllLines(desafiosPath, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) {
                    Desafio d = Desafio.fromLine(l.trim());
                    porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayList<>()).add(d);
                }
            }
        }
        if (Files.exists(usadosPath)) {
            for (String l : Files.readAllLines(usadosPath, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) {
                    usados.add(l.trim());
                }
            }
        }
    }

    /** Pré-calcula os desafios de um chunk a partir dos seus bytes cifrados (selagem ou recuperação). */
    public synchronized void gerar(String chunkId, byte[] cifrado) throws IOException {
        if (porChunk.containsKey(chunkId) || cifrado.length == 0) {
            return;
        }
        List<Desafio> lista = new ArrayList<>();
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int comprimento = Math.min(Wire.DESAFIO_BYTES, cifrado.length);
            int inicio = rng.nextInt(cifrado.length - comprimento + 1);
            byte[] nonce = new byte[16];
            rng.nextBytes(nonce);
            String esperado = resposta(nonce, cifrado, inicio, comprimento);
            Desafio d = new Desafio(chunkId, inicio, comprimento, Base64.getEncoder().encodeToString(nonce), esperado);
            lista.add(d);
            sb.append(d.toLine()).append(System.lineSeparator());
        }
        porChunk.put(chunkId, lista);
        Files.writeString(desafiosPath, sb.toString(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    /** Devolve um desafio ainda não usado para o chunk e marca-o como usado; null se se esgotaram. */
    public synchronized Desafio proximo(String chunkId) throws IOException {
        List<Desafio> lista = porChunk.get(chunkId);
        if (lista == null) {
            return null;
        }
        for (Desafio d : lista) {
            if (!usados.contains(d.chave())) {
                usados.add(d.chave());
                Files.writeString(usadosPath, d.chave() + System.lineSeparator(), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                return d;
            }
        }
        return null;
    }

    public synchronized boolean temDisponiveis(String chunkId) {
        List<Desafio> lista = porChunk.get(chunkId);
        if (lista == null) {
            return false;
        }
        for (Desafio d : lista) {
            if (!usados.contains(d.chave())) {
                return true;
            }
        }
        return false;
    }

    /** SHA-256(nonce || bytes[inicio, inicio+comprimento)), em hexadecimal. A réplica calcula o mesmo. */
    public static String resposta(byte[] nonce, byte[] dados, int inicio, int comprimento) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(nonce);
            md.update(dados, inicio, comprimento);
            return java.util.HexFormat.of().formatHex(md.digest());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
