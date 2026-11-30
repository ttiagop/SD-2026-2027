package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

public final class Placement {

    public record Candidato(String id, long livre) { }

    private record Pontuado(String id, double score) { }

    private static final double DOIS_ELEVADO_53 = (double) (1L << 53);

    private Placement() { }

    public static List<String> choose(String chunkId,
                                      long tamanho,
                                      int count,
                                      List<Candidato> vivas,
                                      Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA, Wire.MARGEM_BYTES);
    }

    public static List<String> choose(String chunkId,
                                      long tamanho,
                                      int count,
                                      List<Candidato> vivas,
                                      Set<String> exclude,
                                      double alfa,
                                      long margemBytes) {
        if (count <= 0 || vivas == null || vivas.isEmpty()) {
            return Collections.emptyList();
        }
        Set<String> excluidas = (exclude == null) ? Collections.emptySet() : exclude;
        long minimoNecessario = tamanho + margemBytes;

        List<Pontuado> elegiveis = new ArrayList<>();
        for (Candidato c : vivas) {
            if (c == null || excluidas.contains(c.id())) {
                continue;
            }
            if (c.livre() < minimoNecessario || c.livre() <= 0) {
                continue;
            }
            double u = hashParaUnidade(chunkId, c.id());
            double peso = Math.pow((double) c.livre(), alfa);
            double score = peso / (-Math.log(u));
            elegiveis.add(new Pontuado(c.id(), score));
        }

        elegiveis.sort(Comparator.comparingDouble(Pontuado::score).reversed()
                .thenComparing(Pontuado::id));

        int limite = Math.min(count, elegiveis.size());
        List<String> escolhidas = new ArrayList<>(limite);
        for (int i = 0; i < limite; i++) {
            escolhidas.add(elegiveis.get(i).id());
        }
        return escolhidas;
    }

    /**
     * Extrai os primeiros 53 bits de SHA-256(chunkId + "|" + replicaId)
     * e mapeia-os para (v + 0.5) / 2^53, estritamente em ]0, 1[.
     */
    static double hashParaUnidade(String chunkId, String replicaId) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
            long primeiros64 = ((hash[0] & 0xFFL) << 56)
                    | ((hash[1] & 0xFFL) << 48)
                    | ((hash[2] & 0xFFL) << 40)
                    | ((hash[3] & 0xFFL) << 32)
                    | ((hash[4] & 0xFFL) << 24)
                    | ((hash[5] & 0xFFL) << 16)
                    | ((hash[6] & 0xFFL) << 8)
                    | (hash[7] & 0xFFL);
            long v = primeiros64 >>> 11; // primeiros 53 bits sem sinal (0 .. 2^53 - 1)
            return (v + 0.5) / DOIS_ELEVADO_53;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponivel no JDK", e);
        }
    }
}
