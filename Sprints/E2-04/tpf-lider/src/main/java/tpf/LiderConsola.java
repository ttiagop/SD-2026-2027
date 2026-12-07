package tpf;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/**
 * E2-04: o líder sem Discord, com os mesmos comandos escritos na consola. Serve para testar e
 * para correr os ensaios sem depender do ritmo do Discord; na apresentação usa-se o LeaderBot.
 *
 * Comandos: registar <texto> | rajada <n> <intervaloMs> | estado | recuperar <de> <ate> |
 *           config r <n> | replica-token | replica-remover <id> | sair
 */
public final class LiderConsola {

    public static void main(String[] args) throws Exception {
        Lider lider = new Lider();
        Runtime.getRuntime().addShutdownHook(new Thread(lider::close, "leader-shutdown"));
        System.out.println("Modo consola. Comandos: registar <texto> | rajada <n> <ms> | estado | recuperar <de> <ate>"
                + " | config r <n> | replica-token | replica-remover <id> | sair");
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String linha;
        while ((linha = in.readLine()) != null) {
            linha = linha.trim();
            if (linha.isEmpty()) {
                continue;
            }
            String[] p = linha.split("\\s+", 2);
            try {
                switch (p[0]) {
                    case "registar" -> {
                        Registo r = lider.arquivoLog.registar("consola", "consola", p.length > 1 ? p[1] : "");
                        System.out.println("Registo gravado com LSN: " + r.getLsn());
                    }
                    case "rajada" -> {
                        String[] a = p[1].split("\\s+");
                        lider.comandos.rajada(Long.parseLong(a[0]), Long.parseLong(a[1]), "consola", "consola",
                                System.out::println);
                    }
                    case "estado" -> System.out.println(lider.comandos.estado());
                    case "recuperar" -> {
                        String[] a = p[1].split("\\s+");
                        Recovery.Resultado res = lider.comandos.recuperar(Long.parseLong(a[0]), Long.parseLong(a[1]));
                        System.out.print(Comandos.formatarRegistos(res.registos()));
                        System.out.println(res.resumo());
                    }
                    case "config" -> System.out.println(lider.comandos.configR(Long.parseLong(p[1].split("\\s+")[1])));
                    case "replica-token" -> System.out.println("TOKEN " + lider.comandos.token());
                    case "replica-remover" -> System.out.println(lider.comandos.removerReplica(p[1].trim()));
                    case "sair" -> {
                        lider.close();
                        System.exit(0);
                    }
                    default -> System.out.println("Comando desconhecido: " + p[0]);
                }
            } catch (Exception e) {
                System.out.println("Erro: " + e.getMessage());
            }
        }
        // stdin fechado (ex.: processo em segundo plano): continua a correr até ser terminado
        Thread.currentThread().join();
    }
}
