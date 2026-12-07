package tpf;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * E2-04: associa as respostas das réplicas (DATA, POSSE, INVENTARIO, MANIFESTO) aos pedidos do líder.
 *
 * Cada pedido (FETCH, POSSE?, INVENTARIO?, MANIFESTO?) leva um identificador <pedido> gerado aqui.
 * A resposta traz o mesmo identificador e é entregue ao tratador registado; se o pedido já tiver
 * expirado (tratador removido), a resposta atrasada é descartada. As respostas chegam nas threads
 * do hub; o mapa é concorrente e cada tratador trata da sua própria sincronização.
 */
public class Pedidos {

    private final AtomicLong contador = new AtomicLong(System.currentTimeMillis() % 1_000_000L * 1000L);
    private final Map<String, BiConsumer<String, String[]>> tratadores = new ConcurrentHashMap<>();
    private volatile BiConsumer<String, String[]> tratadorManifesto;
    private volatile BiConsumer<String, String[]> tratadorInventarioEspontaneo;

    public String novo() {
        return "p" + contador.incrementAndGet();
    }

    /** O tratador recebe (idAutenticadoDaReplica, camposDaMensagem). */
    public void registar(String pedido, BiConsumer<String, String[]> tratador) {
        tratadores.put(pedido, tratador);
    }

    public void remover(String pedido) {
        tratadores.remove(pedido);
    }

    /** MANIFESTO (resposta a MANIFESTO?) não traz <pedido>: só há uma recolha de cada vez. */
    public void setTratadorManifesto(BiConsumer<String, String[]> tratador) {
        this.tratadorManifesto = tratador;
    }

    public void setTratadorInventarioEspontaneo(BiConsumer<String, String[]> tratador) {
        this.tratadorInventarioEspontaneo = tratador;
    }

    /** Entrega uma resposta pelo campo <pedido>; devolve false se ninguém a esperava (atrasada). */
    public boolean entregar(String pedido, String replica, String[] campos) {
        BiConsumer<String, String[]> t = tratadores.get(pedido);
        if (t == null) {
            return false;
        }
        t.accept(replica, campos);
        return true;
    }

    public void entregarManifesto(String replica, String[] campos) {
        BiConsumer<String, String[]> t = tratadorManifesto;
        if (t != null) {
            t.accept(replica, campos);
        }
    }

    public void entregarInventarioEspontaneo(String replica, String[] campos) {
        BiConsumer<String, String[]> t = tratadorInventarioEspontaneo;
        if (t != null) {
            t.accept(replica, campos);
        }
    }
}
