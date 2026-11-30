package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class Catalog {

    public static final String DEFAULT_CATALOGO_FILE = "catalogo.txt";

    public enum EstadoChunk {
        SELADO,
        DURAVEL
    }

    public static final class EntradaCatalogo {
        private final String chunkId;
        private final long lsnDe;
        private final long lsnAte;
        private final int tamanho;
        private final Set<String> replicas;
        private EstadoChunk estado;

        public EntradaCatalogo(String chunkId,
                               long lsnDe,
                               long lsnAte,
                               int tamanho,
                               Set<String> replicas,
                               EstadoChunk estado) {
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
            this.replicas = new LinkedHashSet<>(replicas);
            this.estado = estado;
        }

        public String getChunkId() {
            return chunkId;
        }

        public long getLsnDe() {
            return lsnDe;
        }

        public long getLsnAte() {
            return lsnAte;
        }

        public int getTamanho() {
            return tamanho;
        }

        public Set<String> getReplicas() {
            return Collections.unmodifiableSet(new LinkedHashSet<>(replicas));
        }

        public EstadoChunk getEstado() {
            return estado;
        }

        public String toLine() {
            String listaReplicas = String.join(",", replicas);
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";" + listaReplicas + ";" + estado.name();
        }

        public static EntradaCatalogo fromLine(String linha) {
            String[] p = linha.split(";", -1);
            if (p.length != 6) {
                throw new IllegalArgumentException("Linha de catalogo invalida: " + linha);
            }
            String chunkId = p[0].trim();
            long lsnDe = Long.parseLong(p[1].trim());
            long lsnAte = Long.parseLong(p[2].trim());
            int tamanho = Integer.parseInt(p[3].trim());
            Set<String> reps = new LinkedHashSet<>();
            if (!p[4].isBlank()) {
                for (String r : p[4].split(",")) {
                    String trimmed = r.trim();
                    if (!trimmed.isEmpty()) {
                        reps.add(trimmed);
                    }
                }
            }
            EstadoChunk estado = EstadoChunk.valueOf(p[5].trim());
            return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, reps, estado);
        }
    }

    public record ResumoCatalogo(
            int totalSelados,
            int totalDuraveis,
            int totalSubreplicados,
            Map<String, Integer> chunksPorReplica
    ) { }

    private final Path catalogoPath;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog() throws IOException {
        this(Paths.get(DEFAULT_CATALOGO_FILE));
    }

    public Catalog(Path catalogoPath) throws IOException {
        this.catalogoPath = catalogoPath;
        carregar();
    }

    private synchronized void carregar() throws IOException {
        if (!Files.exists(catalogoPath)) {
            return;
        }
        List<String> linhas = Files.readAllLines(catalogoPath, StandardCharsets.UTF_8);
        for (String linha : linhas) {
            if (linha.isBlank()) {
                continue;
            }
            EntradaCatalogo e = EntradaCatalogo.fromLine(linha);
            entradas.put(e.getChunkId(), e);
        }
        System.out.println("Catalogo carregado: " + entradas.size() + " chunks.");
    }

    public synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, int tamanho) throws IOException {
        if (!entradas.containsKey(chunkId)) {
            entradas.put(chunkId, new EntradaCatalogo(
                    chunkId, lsnDe, lsnAte, tamanho, Collections.emptySet(), EstadoChunk.SELADO));
            gravarAtomico();
        }
    }

    /**
     * Regista a confirmação de uma réplica para `chunkId` e promove para DURAVEL
     * quando as cópias atingem max(W_MIN, floor(R/2) + 1).
     * Devolve true se o chunk transitou agora de SELADO para DURAVEL.
     */
    public synchronized boolean confirmar(String chunkId, String replicaId, int rAlvo) throws IOException {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null) {
            return false;
        }
        boolean adicionada = entrada.replicas.add(replicaId);
        boolean passouADuravel = false;
        int necessarios = Wire.acksNecessarios(rAlvo);
        if (entrada.estado == EstadoChunk.SELADO && entrada.replicas.size() >= necessarios) {
            entrada.estado = EstadoChunk.DURAVEL;
            passouADuravel = true;
        }
        if (adicionada || passouADuravel) {
            gravarAtomico();
        }
        return passouADuravel;
    }

    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null) {
            return Collections.emptySet();
        }
        return entrada.getReplicas();
    }

    public synchronized EntradaCatalogo getEntrada(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) {
            return null;
        }
        return new EntradaCatalogo(e.chunkId, e.lsnDe, e.lsnAte, e.tamanho, e.replicas, e.estado);
    }

    public synchronized ResumoCatalogo resumo(int rAlvo) {
        int selados = 0;
        int duraveis = 0;
        int subreplicados = 0;
        Map<String, Integer> porReplica = new HashMap<>();

        for (EntradaCatalogo e : entradas.values()) {
            if (e.estado == EstadoChunk.DURAVEL) {
                duraveis++;
            } else {
                selados++;
            }
            if (e.replicas.size() < rAlvo) {
                subreplicados++;
            }
            for (String r : e.replicas) {
                porReplica.merge(r, 1, Integer::sum);
            }
        }
        return new ResumoCatalogo(selados, duraveis, subreplicados, Collections.unmodifiableMap(porReplica));
    }

    public synchronized void gravarAtomico() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.toLine()).append(System.lineSeparator());
        }
        Path parent = catalogoPath.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = catalogoPath.resolveSibling(catalogoPath.getFileName().toString() + ".tmp");
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
        Files.move(tmp, catalogoPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}
