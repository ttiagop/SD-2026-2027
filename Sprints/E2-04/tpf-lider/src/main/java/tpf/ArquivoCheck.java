package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * E2-04: ferramenta de análise. Lê apenas ficheiros (do líder e das réplicas) e escreve um
 * relatório com seis secções: durabilidade, replicação final, ocupação, reparações,
 * zero-knowledge e integridade.
 *
 * Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
 *   - pastaReplica pode ser a pasta dados-<id> ou uma pasta que contenha dados-* e eventos-*.txt;
 *   - a execução de referência (para a durabilidade) é <pastaLider>/referencia/registos.log e
 *     <pastaLider>/referencia/eventos-lider.txt, copiados antes de apagar o disco do líder;
 *   - R lê-se de -Dtpf.r (por omissão 3).
 */
public final class ArquivoCheck {

    private record Evento(long instante, String tipo, String detalhe) { }

    private record Replica(String id, Path dados, Path eventos) { }

    private final StringBuilder out = new StringBuilder();
    private final Path pastaLider;
    private final List<Replica> replicas = new ArrayList<>();
    private final Path falhas;
    private final int r = Wire.r();

    private ArquivoCheck(Path pastaLider, List<Path> pastasReplica, Path falhas) throws IOException {
        this.pastaLider = pastaLider;
        this.falhas = falhas;
        Set<String> vistos = new HashSet<>();
        for (Path p : pastasReplica) {
            for (Replica rep : descobrir(p)) {
                if (vistos.add(rep.id())) {
                    replicas.add(rep);
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(1);
        }
        Path lider = Paths.get(args[0]);
        List<Path> reps = new ArrayList<>();
        Path falhas = null;
        for (int i = 1; i < args.length; i++) {
            Path p = Paths.get(args[i]);
            if (i == args.length - 1 && Files.isRegularFile(p)) {
                falhas = p;
            } else {
                reps.add(p);
            }
        }
        ArquivoCheck c = new ArquivoCheck(lider, reps, falhas);
        String relatorio = c.executar();
        System.out.print(relatorio);
        Path destino = lider.resolve("relatorio-arquivo.txt");
        Files.writeString(destino, relatorio, StandardCharsets.UTF_8);
        System.out.println("\nRelatorio gravado em " + destino);
    }

    private String executar() throws Exception {
        linha("ArquivoCheck — líder: " + pastaLider.toAbsolutePath() + " | réplicas: " + idsReplicas() + " | R=" + r);
        durabilidade();
        replicacao();
        ocupacao();
        reparacoes();
        zeroKnowledge();
        integridade();
        return out.toString();
    }

    // ================================================================== 1. durabilidade

    private void durabilidade() throws IOException {
        titulo("1. Durabilidade");
        Map<Long, Registo> fin = lerLog(pastaLider.resolve("registos.log"));
        Path refDir = pastaLider.resolve("referencia");
        Map<Long, Registo> ref = lerLog(refDir.resolve("registos.log"));
        linha("registos.log final: " + fin.size() + " registos" + intervalo(fin.keySet()));
        if (ref.isEmpty()) {
            linha("(sem execução de referência em " + refDir + "; compara-se só a continuidade do log final)");
            List<Long> lacunas = new ArrayList<>();
            long esperado = 1;
            for (long lsn : fin.keySet()) {
                while (esperado < lsn) {
                    lacunas.add(esperado++);
                }
                esperado = lsn + 1;
            }
            linha("LSN em falta no log final: " + (lacunas.isEmpty() ? "nenhum" : comprimir(lacunas)));
            return;
        }
        linha("registos.log de referência: " + ref.size() + " registos" + intervalo(ref.keySet()));

        List<Evento> evRef = lerEventos(Files.exists(refDir.resolve("eventos-lider.txt"))
                ? refDir.resolve("eventos-lider.txt") : pastaLider.resolve("eventos-lider.txt"));
        Map<String, long[]> selados = new HashMap<>();
        Set<String> duraveis = new HashSet<>();
        for (Evento e : evRef) {
            if (e.tipo().equals("SELADO")) {
                Map<String, String> kv = kv(e.detalhe());
                selados.put(kv.get("chunkId"), new long[]{Long.parseLong(kv.get("de")), Long.parseLong(kv.get("ate"))});
            } else if (e.tipo().equals("DURAVEL")) {
                duraveis.add(e.detalhe().trim());
            }
        }
        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> seladosSemDuravel = new ArrayList<>();
        List<Long> duraveisPerdidos = new ArrayList<>();
        List<Long> alterados = new ArrayList<>();
        for (Map.Entry<Long, Registo> e : ref.entrySet()) {
            long lsn = e.getKey();
            Registo f = fin.get(lsn);
            if (f != null) {
                if (!f.getTexto().equals(e.getValue().getTexto())) {
                    alterados.add(lsn);
                }
                continue;
            }
            String chunk = null;
            for (Map.Entry<String, long[]> s : selados.entrySet()) {
                if (lsn >= s.getValue()[0] && lsn <= s.getValue()[1]) {
                    chunk = s.getKey();
                    break;
                }
            }
            if (chunk == null) {
                nuncaSelados.add(lsn);
            } else if (duraveis.contains(chunk)) {
                duraveisPerdidos.add(lsn);
            } else {
                seladosSemDuravel.add(lsn);
            }
        }
        linha("LSN em falta, nunca selados (chunk aberto): " + contar(nuncaSelados));
        linha("LSN em falta, selados sem DURAVEL (à espera de ACK): " + contar(seladosSemDuravel));
        linha("LSN em falta de chunks DURAVEL (registos duráveis perdidos): " + contar(duraveisPerdidos));
        linha("LSN com conteúdo diferente do de referência: " + contar(alterados));
        linha("=> registos duráveis perdidos: " + duraveisPerdidos.size());
    }

    // ================================================================== 2. replicação final

    private Map<String, Catalog.EntradaCatalogo> catalogo;
    private final Map<String, Set<String>> temDeFacto = new TreeMap<>();
    private final Map<String, Set<String>> copiasCorrompidas = new TreeMap<>();

    private void replicacao() throws Exception {
        titulo("2. Replicação final");
        catalogo = new LinkedHashMap<>();
        Path cat = pastaLider.resolve("catalogo.txt");
        if (Files.exists(cat)) {
            for (String l : Files.readAllLines(cat, StandardCharsets.UTF_8)) {
                if (!l.isBlank()) {
                    Catalog.EntradaCatalogo e = Catalog.EntradaCatalogo.fromLine(l.trim());
                    catalogo.put(e.getChunkId(), e);
                }
            }
        }
        for (Replica rep : replicas) {
            for (String id : chunksDe(rep)) {
                byte[] bytes = Files.readAllBytes(rep.dados().resolve(id + ".bin"));
                if (sha256(bytes).equalsIgnoreCase(id)) {
                    temDeFacto.computeIfAbsent(id, k -> new TreeSet<>()).add(rep.id());
                } else {
                    copiasCorrompidas.computeIfAbsent(id, k -> new TreeSet<>()).add(rep.id());
                }
            }
        }
        int menos = 0, exato = 0, mais = 0, divergentes = 0;
        StringBuilder detalhe = new StringBuilder();
        for (Catalog.EntradaCatalogo e : catalogo.values()) {
            Set<String> facto = temDeFacto.getOrDefault(e.getChunkId(), Set.of());
            Set<String> noCat = new TreeSet<>(e.getReplicas());
            int n = facto.size();
            if (n < r) menos++;
            else if (n == r) exato++;
            else mais++;
            boolean igual = noCat.equals(facto);
            if (!igual) divergentes++;
            detalhe.append(String.format("  %s LSN %d-%d: de facto %s | catálogo %s%s%s%n",
                    e.getChunkId().substring(0, 12), e.getLsnDe(), e.getLsnAte(), facto, noCat,
                    igual ? "" : "  <- DIFERENTE",
                    copiasCorrompidas.containsKey(e.getChunkId())
                            ? "  (cópias com hash errado: " + copiasCorrompidas.get(e.getChunkId()) + ")" : ""));
        }
        Set<String> orfaos = new TreeSet<>(temDeFacto.keySet());
        orfaos.removeAll(catalogo.keySet());
        linha("Chunks no catálogo: " + catalogo.size());
        linha("Chunks com menos de R cópias (de facto): " + menos);
        linha("Chunks com exatamente R cópias (de facto): " + exato);
        linha("Chunks com mais de R cópias (de facto): " + mais);
        linha("Chunks em que o catálogo difere das pastas: " + divergentes);
        linha("Chunks nas réplicas que o catálogo não conhece: " + orfaos.size());
        linha("Cópias com hash diferente do chunkId (adulteradas): " + copiasCorrompidas.values().stream().mapToInt(Set::size).sum());
        if (catalogo.size() <= 200) {
            out.append(detalhe);
        }
    }

    // ================================================================== 3. ocupação

    private void ocupacao() throws IOException {
        titulo("3. Ocupação");
        List<Double> pcts = new ArrayList<>();
        for (Replica rep : replicas) {
            long usados = 0;
            for (String id : chunksDe(rep)) {
                usados += Files.size(rep.dados().resolve(id + ".bin"));
            }
            long quota = -1;
            int recusasQuota = 0;
            for (Evento e : lerEventos(rep.eventos())) {
                if (e.tipo().equals("ARRANQUE")) {
                    String q = kv(e.detalhe()).get("quota");
                    if (q != null) {
                        quota = Long.parseLong(q);
                    }
                } else if (e.tipo().equals("QUOTA")) {
                    recusasQuota++;
                }
            }
            double pct = quota > 0 ? 100.0 * usados / quota : 0;
            if (quota > 0) {
                pcts.add(pct);
            }
            linha(String.format("%-6s usados %9d B | quota %9s B | %6.2f %% | recusas QUOTA: %d%s",
                    rep.id(), usados, quota > 0 ? Long.toString(quota) : "?", pct, recusasQuota,
                    quota > 0 && usados > quota ? "  <- ACIMA DA QUOTA" : ""));
        }
        double media = pcts.stream().mapToDouble(d -> d).average().orElse(0);
        double var = pcts.stream().mapToDouble(d -> (d - media) * (d - media)).average().orElse(0);
        linha(String.format("Ocupação média %.2f %% | desvio-padrão %.2f pontos percentuais", media, Math.sqrt(var)));
    }

    // ================================================================== 4. reparações

    private void reparacoes() throws IOException {
        titulo("4. Reparações");
        if (falhas == null) {
            linha("(sem falhas.txt)");
            return;
        }
        List<Evento> ev = eventosLider();
        List<String[]> lista = new ArrayList<>();
        for (String l : Files.readAllLines(falhas, StandardCharsets.UTF_8)) {
            if (!l.isBlank()) {
                lista.add(l.trim().split(";"));
            }
        }
        for (int i = 0; i < lista.size(); i++) {
            String rep = lista.get(i)[0].trim();
            long tFalha = Long.parseLong(lista.get(i)[1].trim());
            long tFim = (i + 1 < lista.size()) ? Long.parseLong(lista.get(i + 1)[1].trim()) : Long.MAX_VALUE;
            Long tMorta = null;
            Long tPrimeira = null;
            Map<String, Set<String>> destinos = new LinkedHashMap<>();
            for (Evento e : ev) {
                if (e.instante() < tFalha || e.instante() >= tFim) {
                    continue;
                }
                if (tMorta == null && e.tipo().equals("MORTA") && e.detalhe().trim().equals(rep)) {
                    tMorta = e.instante();
                } else if (tMorta != null && e.tipo().equals("REPARACAO")) {
                    String[] d = e.detalhe().split(";");
                    if (tPrimeira == null) {
                        tPrimeira = e.instante();
                    }
                    destinos.computeIfAbsent(d[0], k -> new HashSet<>()).add(d[2]);
                }
            }
            Long tUltimoAck = null;
            int confirmados = 0;
            Set<String> feitos = new HashSet<>();
            for (Evento e : ev) {
                if (tMorta == null || e.instante() < tMorta || e.instante() >= tFim || !e.tipo().equals("ACK")) {
                    continue;
                }
                String[] d = e.detalhe().trim().split(" ");
                if (d.length == 2 && destinos.getOrDefault(d[0], Set.of()).contains(d[1])) {
                    tUltimoAck = e.instante();
                    if (feitos.add(d[0] + d[1])) {
                        confirmados++;
                    }
                }
            }
            linha("Falha de " + rep + " em " + tFalha + ":");
            linha("  MORTA: " + (tMorta == null ? "não declarada" : "+" + seg(tMorta - tFalha) + " s"));
            linha("  primeira REPARACAO: " + (tPrimeira == null ? "-" : "+" + seg(tPrimeira - tFalha) + " s"));
            linha("  último ACK de reparação: " + (tUltimoAck == null ? "-" : "+" + seg(tUltimoAck - tFalha) + " s"
                    + " (duração desde MORTA: " + seg(tUltimoAck - tMorta) + " s)"));
            linha("  chunks reparados: " + destinos.size() + " (cópias confirmadas: " + confirmados + ")");
        }
    }

    // ================================================================== 5. zero-knowledge

    private void zeroKnowledge() throws IOException {
        titulo("5. Zero-knowledge");
        Set<String> textos = new LinkedHashSet<>();
        for (Registo reg : lerLog(pastaLider.resolve("registos.log")).values()) {
            if (reg.getTexto().length() > 8) textos.add(reg.getTexto());
        }
        for (Registo reg : lerLog(pastaLider.resolve("referencia").resolve("registos.log")).values()) {
            if (reg.getTexto().length() > 8) textos.add(reg.getTexto());
        }
        // índice pelos primeiros 8 bytes de cada texto: uma passagem por ficheiro, sem comparar texto a texto
        Map<Long, List<byte[]>> porPrefixo = new HashMap<>();
        for (String t : textos) {
            byte[] b = t.getBytes(StandardCharsets.UTF_8);
            porPrefixo.computeIfAbsent(prefixo(b, 0), k -> new ArrayList<>()).add(b);
        }
        int ficheiros = 0;
        int ocorrencias = 0;
        List<String> onde = new ArrayList<>();
        for (Replica rep : replicas) {
            List<Path> lista = new ArrayList<>();
            try (Stream<Path> s = Files.list(rep.dados())) {
                s.filter(Files::isRegularFile).forEach(lista::add);
            }
            if (rep.eventos() != null && Files.exists(rep.eventos())) {
                lista.add(rep.eventos());
            }
            for (Path f : lista) {
                ficheiros++;
                byte[] dados = Files.readAllBytes(f);
                for (int i = 0; i + 8 <= dados.length; i++) {
                    List<byte[]> cand = porPrefixo.get(prefixo(dados, i));
                    if (cand == null) {
                        continue;
                    }
                    for (byte[] t : cand) {
                        if (igual(dados, i, t)) {
                            ocorrencias++;
                            if (onde.size() < 10) {
                                onde.add(f + " @" + i + ": \"" + new String(t, StandardCharsets.UTF_8) + "\"");
                            }
                        }
                    }
                }
            }
        }
        linha("Textos de registos com mais de 8 caracteres procurados: " + textos.size());
        linha("Ficheiros das réplicas analisados: " + ficheiros);
        linha("Ocorrências de texto em claro: " + ocorrencias);
        for (String o : onde) {
            linha("  " + o);
        }
    }

    // ================================================================== 6. integridade

    private void integridade() throws IOException {
        titulo("6. Integridade");
        Map<String, int[]> porReplica = new TreeMap<>();
        List<String> detalhes = new ArrayList<>();
        for (Evento e : eventosLider()) {
            boolean integ = e.tipo().equals("INTEGRIDADE");
            boolean posse = e.tipo().equals("POSSE_FALHOU");
            if (!integ && !posse) {
                continue;
            }
            String[] d = e.detalhe().split(";");
            String rep = d.length > 1 ? d[1] : "?";
            int[] c = porReplica.computeIfAbsent(rep, k -> new int[2]);
            c[integ ? 0 : 1]++;
            detalhes.add(e.instante() + " " + e.tipo() + " " + e.detalhe());
        }
        if (porReplica.isEmpty()) {
            linha("Sem eventos INTEGRIDADE nem POSSE_FALHOU.");
        }
        for (Map.Entry<String, int[]> e : porReplica.entrySet()) {
            linha(String.format("%-10s INTEGRIDADE: %d | POSSE_FALHOU: %d", e.getKey(), e.getValue()[0], e.getValue()[1]));
        }
        for (String d : detalhes) {
            linha("  " + d);
        }
    }

    // ================================================================== auxiliares

    /** Eventos do líder: os da execução de referência (se o disco se perdeu) seguidos dos atuais. */
    private List<Evento> eventosLider() throws IOException {
        Map<String, Evento> unicos = new LinkedHashMap<>();
        for (Path p : List.of(pastaLider.resolve("referencia").resolve("eventos-lider.txt"), pastaLider.resolve("eventos-lider.txt"))) {
            for (Evento e : lerEventos(p)) {
                unicos.putIfAbsent(e.instante() + ";" + e.tipo() + ";" + e.detalhe(), e);
            }
        }
        List<Evento> ev = new ArrayList<>(unicos.values());
        ev.sort(java.util.Comparator.comparingLong(Evento::instante));
        return ev;
    }

    private static List<Replica> descobrir(Path p) throws IOException {
        List<Replica> res = new ArrayList<>();
        String nome = p.getFileName().toString();
        if (Files.isDirectory(p) && nome.startsWith("dados-")) {
            String id = nome.substring("dados-".length());
            res.add(new Replica(id, p, p.toAbsolutePath().getParent().resolve("eventos-" + id + ".txt")));
            return res;
        }
        if (Files.isDirectory(p)) {
            try (Stream<Path> s = Files.list(p)) {
                for (Path q : s.sorted().toList()) {
                    String n = q.getFileName().toString();
                    if (Files.isDirectory(q) && n.startsWith("dados-")) {
                        String id = n.substring("dados-".length());
                        res.add(new Replica(id, q, p.resolve("eventos-" + id + ".txt")));
                    }
                }
            }
        }
        return res;
    }

    private static List<String> chunksDe(Replica rep) throws IOException {
        List<String> ids = new ArrayList<>();
        if (!Files.isDirectory(rep.dados())) {
            return ids;
        }
        try (Stream<Path> s = Files.list(rep.dados())) {
            s.map(q -> q.getFileName().toString())
                    .filter(n -> n.endsWith(".bin"))
                    .map(n -> n.substring(0, n.length() - 4))
                    .filter(n -> n.matches("[0-9a-fA-F]{64}"))
                    .sorted()
                    .forEach(ids::add);
        }
        return ids;
    }

    private static Map<Long, Registo> lerLog(Path p) throws IOException {
        Map<Long, Registo> m = new TreeMap<>();
        if (!Files.exists(p)) {
            return m;
        }
        for (String l : Files.readAllLines(p, StandardCharsets.UTF_8)) {
            if (!l.isBlank()) {
                Registo reg = Registo.fromLine(l.trim());
                m.put(reg.getLsn(), reg);
            }
        }
        return m;
    }

    private static List<Evento> lerEventos(Path p) throws IOException {
        List<Evento> ev = new ArrayList<>();
        if (p == null || !Files.exists(p)) {
            return ev;
        }
        for (String l : Files.readAllLines(p, StandardCharsets.UTF_8)) {
            String[] c = l.split(";", 3);
            if (c.length < 2) {
                continue;
            }
            try {
                ev.add(new Evento(Long.parseLong(c[0].trim()), c[1].trim(), c.length > 2 ? c[2] : ""));
            } catch (NumberFormatException ignored) { }
        }
        return ev;
    }

    private static Map<String, String> kv(String detalhe) {
        Map<String, String> m = new HashMap<>();
        for (String par : detalhe.split(",")) {
            int i = par.indexOf('=');
            if (i > 0) {
                m.put(par.substring(0, i).trim(), par.substring(i + 1).trim());
            }
        }
        return m;
    }

    private static long prefixo(byte[] b, int i) {
        long v = 0;
        for (int k = 0; k < 8; k++) {
            v = (v << 8) | (b[i + k] & 0xff);
        }
        return v;
    }

    private static boolean igual(byte[] dados, int i, byte[] t) {
        if (i + t.length > dados.length) {
            return false;
        }
        for (int k = 0; k < t.length; k++) {
            if (dados[i + k] != t[k]) {
                return false;
            }
        }
        return true;
    }

    private static String sha256(byte[] b) throws Exception {
        return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    private String idsReplicas() {
        List<String> ids = new ArrayList<>();
        for (Replica rep : replicas) {
            ids.add(rep.id());
        }
        return String.join(", ", ids);
    }

    private static String intervalo(Set<Long> lsns) {
        if (lsns.isEmpty()) {
            return "";
        }
        long min = lsns.stream().mapToLong(x -> x).min().orElse(0);
        long max = lsns.stream().mapToLong(x -> x).max().orElse(0);
        return " (LSN " + min + ".." + max + ")";
    }

    private static String contar(List<Long> l) {
        return l.size() + (l.isEmpty() ? "" : " [" + comprimir(l) + "]");
    }

    private static String comprimir(List<Long> l) {
        List<String> partes = new ArrayList<>();
        int i = 0;
        while (i < l.size()) {
            int j = i;
            while (j + 1 < l.size() && l.get(j + 1) == l.get(j) + 1) {
                j++;
            }
            partes.add(i == j ? Long.toString(l.get(i)) : l.get(i) + "-" + l.get(j));
            i = j + 1;
        }
        return String.join(", ", partes);
    }

    private static String seg(long ms) {
        return String.format("%.1f", ms / 1000.0);
    }

    private void titulo(String t) {
        out.append(System.lineSeparator()).append("== ").append(t).append(" ==").append(System.lineSeparator());
    }

    private void linha(String t) {
        out.append(t).append(System.lineSeparator());
    }
}
