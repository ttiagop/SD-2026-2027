package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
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

    /** Resultado de abrir um manifesto: a versão que estava dentro do texto cifrado e as entradas. */
    public record ManifestoLido(long versao, List<EntradaCatalogo> entradas) { }

    public static final String CABECALHO_MANIFESTO = "TPF-MANIFESTO";

    private final Path catalogoPath;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    // E2-04: contador de alterações, para o reconciliador saber se o manifesto está desatualizado
    private long alteracoes = 0;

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
        alteracoes++;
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

    // ===================================================================== E2-04

    public synchronized long getAlteracoes() {
        return alteracoes;
    }

    public synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    public synchronized int tamanho() {
        return entradas.size();
    }

    /** Cópia de todas as entradas, para percorrer sem segurar o monitor do catálogo. */
    public synchronized List<EntradaCatalogo> todas() {
        List<EntradaCatalogo> out = new ArrayList<>(entradas.size());
        for (EntradaCatalogo e : entradas.values()) {
            out.add(new EntradaCatalogo(e.chunkId, e.lsnDe, e.lsnAte, e.tamanho, e.replicas, e.estado));
        }
        return out;
    }

    /** Acrescenta uma cópia confirmada (INVENTARIO, reparação). Devolve true se não estava registada. */
    public synchronized boolean adicionarReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.add(replica)) {
            return false;
        }
        gravarAtomico();
        return true;
    }

    /** Retira uma cópia (DELETE, POSSE_FALHOU, INTEGRIDADE, réplica MORTA). */
    public synchronized boolean removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null || !e.replicas.remove(replica)) {
            return false;
        }
        gravarAtomico();
        return true;
    }

    /** Chunks cujo intervalo de LSN interseta [lsnDe, lsnAte], por ordem de LSN. */
    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> out = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnAte >= lsnDe && e.lsnDe <= lsnAte) {
                out.add(new EntradaCatalogo(e.chunkId, e.lsnDe, e.lsnAte, e.tamanho, e.replicas, e.estado));
            }
        }
        out.sort(Comparator.comparingLong(EntradaCatalogo::getLsnDe));
        return out;
    }

    /**
     * Cópias que contam para R: as confirmadas em réplicas que não estão MORTA (VIVA e SUSPEITA).
     * Com a Falha 4 ativa, contam só as VIVA.
     */
    public Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        Set<String> copias = copias(chunkId);
        Set<String> out = new LinkedHashSet<>();
        for (String r : copias) {
            boolean conta = Wire.falha(4) ? registry.viva(r) : registry.naoMorta(r);
            if (conta) {
                out.add(r);
            }
        }
        return out;
    }

    public synchronized long maiorLsn() {
        long max = 0;
        for (EntradaCatalogo e : entradas.values()) {
            max = Math.max(max, e.lsnAte);
        }
        return max;
    }

    /** Serializa o catálogo completo. A versão vai dentro do texto, que depois é cifrado. */
    public synchronized byte[] paraManifesto(long versao) {
        StringBuilder sb = new StringBuilder();
        sb.append(CABECALHO_MANIFESTO).append(';').append(versao).append(';').append(entradas.size()).append('\n');
        for (EntradaCatalogo e : entradas.values()) {
            sb.append(e.toLine()).append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Reconstrói as entradas a partir do texto em claro de um manifesto (já decifrado). */
    public static ManifestoLido deManifesto(byte[] texto) {
        String conteudo = new String(texto, StandardCharsets.UTF_8);
        int fim = conteudo.indexOf('\u0000');
        if (fim >= 0) {
            conteudo = conteudo.substring(0, fim); // ignora o padding
        }
        String[] linhas = conteudo.split("\n");
        if (linhas.length == 0 || !linhas[0].startsWith(CABECALHO_MANIFESTO + ";")) {
            throw new IllegalArgumentException("Manifesto sem cabecalho");
        }
        String[] cab = linhas[0].split(";");
        long versao = Long.parseLong(cab[1].trim());
        int n = Integer.parseInt(cab[2].trim());
        List<EntradaCatalogo> lista = new ArrayList<>();
        for (int i = 1; i < linhas.length; i++) {
            if (!linhas[i].isBlank()) {
                lista.add(EntradaCatalogo.fromLine(linhas[i].trim()));
            }
        }
        if (lista.size() != n) {
            throw new IllegalArgumentException("Manifesto truncado: " + lista.size() + " de " + n + " entradas");
        }
        return new ManifestoLido(versao, lista);
    }

    /** Recuperação total: substitui o catálogo pelo do manifesto escolhido. */
    public synchronized void substituirTudo(Collection<EntradaCatalogo> novas) throws IOException {
        entradas.clear();
        for (EntradaCatalogo e : novas) {
            entradas.put(e.chunkId, new EntradaCatalogo(e.chunkId, e.lsnDe, e.lsnAte, e.tamanho, e.replicas, e.estado));
        }
        gravarAtomico();
    }

    /** Recuperação total: chunk que não estava no manifesto mas que uma réplica tem e que autentica com a MK. */
    public synchronized void adicionarEntrada(String chunkId, long lsnDe, long lsnAte, int tamanho,
                                              Set<String> replicas, EstadoChunk estado) throws IOException {
        if (entradas.containsKey(chunkId)) {
            entradas.get(chunkId).replicas.addAll(replicas);
        } else {
            entradas.put(chunkId, new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, replicas, estado));
        }
        gravarAtomico();
    }

    /** Recuperação total: o inventário de uma réplica é a verdade sobre o que ela tem. */
    public synchronized void definirReplicasPorInventario(String replica, Set<String> chunksDaReplica) throws IOException {
        boolean mudou = false;
        for (EntradaCatalogo e : entradas.values()) {
            if (chunksDaReplica.contains(e.chunkId)) {
                mudou |= e.replicas.add(replica);
            } else {
                mudou |= e.replicas.remove(replica);
            }
        }
        if (mudou) {
            gravarAtomico();
        }
    }
}
