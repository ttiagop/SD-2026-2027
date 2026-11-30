package tpf;

import net.dv8tion.jda.api.entities.Role;
import net.dv8tion.jda.api.entities.channel.ChannelType;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.utils.FileUpload;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

public class BotListener extends ListenerAdapter {
    private final ArquivoLog arquivoLog;
    private final PubSubHub pubSubHub;
    private final ReplicaRegistry replicaRegistry;
    private final Catalog catalog;
    private final ReplicationManager replicationManager;

    public BotListener(ArquivoLog arquivoLog,
                       PubSubHub pubSubHub,
                       ReplicaRegistry replicaRegistry,
                       Catalog catalog,
                       ReplicationManager replicationManager) {
        this.arquivoLog = arquivoLog;
        this.pubSubHub = pubSubHub;
        this.replicaRegistry = replicaRegistry;
        this.catalog = catalog;
        this.replicationManager = replicationManager;
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        // Ignorar bots impede que o bot responda às suas próprias mensagens em ciclo.
        if (event.getAuthor().isBot() || event.isWebhookMessage()) {
            return;
        }
        if (!event.isFromGuild() || event.getChannelType() != ChannelType.TEXT) {
            return;
        }
        if (!"arquivo".equals(event.getChannel().getName())) {
            return;
        }

        String texto = event.getMessage().getContentRaw();
        if (texto.isBlank()) {
            return;
        }

        String autor = event.getAuthor().getName();
        String canal = event.getChannel().getName();
        try {
            Registo r = arquivoLog.registar(autor, canal, texto);
            event.getChannel().sendMessage("Registo gravado com LSN: " + r.getLsn()).queue();
        } catch (Exception e) {
            event.getChannel().sendMessage("Erro ao gravar registo: " + e.getMessage()).queue();
        }
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String comando = event.getName();

        // Verificação de papel admin-arquivo antes de qualquer comando de administração
        boolean administrativo = "config".equals(comando)
                || "replica-token".equals(comando)
                || "replica-remover".equals(comando);
        if (administrativo && !temPapelAdmin(event)) {
            erro(event, "Este comando exige o papel admin-arquivo.");
            return;
        }

        if ("estado".equals(comando)) {
            tratarEstado(event);
        } else if ("registar".equals(comando)) {
            OptionMapping argumento = event.getOption("texto");
            if (argumento == null || argumento.getAsString().isBlank()) {
                event.reply("Erro: o texto a registar não pode estar vazio.")
                        .setEphemeral(true)
                        .queue();
                return;
            }

            String texto = argumento.getAsString();
            String autor = event.getUser().getName();
            String canal = event.getChannel().getName();

            try {
                Registo r = arquivoLog.registar(autor, canal, texto);
                String resposta = "Registo gravado com LSN: " + r.getLsn();

                if (resposta.length() > 2000) {
                    event.reply("Registo gravado com LSN: " + r.getLsn() + " (texto em anexo)")
                            .addFiles(FileUpload.fromData(texto.getBytes(StandardCharsets.UTF_8), "texto.txt"))
                            .queue();
                } else {
                    event.reply(resposta).setAllowedMentions(Collections.emptyList()).queue();
                }
            } catch (Exception e) {
                event.reply("Erro ao gravar registo: " + e.getMessage()).setEphemeral(true).queue();
            }
        } else if ("recuperar".equals(comando)) {
            OptionMapping argumentoDe = event.getOption("de");
            OptionMapping argumentoAte = event.getOption("ate");
            if (argumentoDe == null || argumentoAte == null) {
                event.reply("Erro: indica os argumentos de e ate.")
                        .setEphemeral(true)
                        .queue();
                return;
            }

            long de = argumentoDe.getAsLong();
            long ate = argumentoAte.getAsLong();
            if (de < 1 || ate < de) {
                event.reply("Erro: o intervalo deve respeitar 1 <= de <= ate.")
                        .setEphemeral(true)
                        .queue();
                return;
            }

            event.reply("/recuperar recebido: de=" + de + ", ate=" + ate + " — ainda não implementado.")
                    .queue();
        } else if ("config".equals(comando)) {
            tratarConfig(event);
        } else if ("replica-token".equals(comando)) {
            tratarReplicaToken(event);
        } else if ("replica-remover".equals(comando)) {
            tratarReplicaRemover(event);
        } else if ("rajada".equals(comando)) {
            tratarRajada(event);
        }
    }

    private void tratarEstado(SlashCommandInteractionEvent event) {
        int rAlvo = replicationManager.getRAlvo();
        List<ReplicaRegistry.ReplicaSnapshot> replicas = replicaRegistry.snapshot();
        Catalog.ResumoCatalogo resumo = catalog.resumo(rAlvo);

        StringBuilder sb = new StringBuilder();
        sb.append("**Estado do Arquivo** (R=").append(rAlvo)
                .append(", W=").append(Wire.acksNecessarios(rAlvo)).append(")\n\n");

        sb.append("**Réplicas:**\n");
        if (replicas.isEmpty()) {
            sb.append("- (nenhuma réplica ativa/registada com heartbeat)\n");
        } else {
            for (ReplicaRegistry.ReplicaSnapshot r : replicas) {
                int chunksNaReplica = resumo.chunksPorReplica().getOrDefault(r.id(), 0);
                sb.append("- `").append(r.id()).append("`: **").append(r.estado().name()).append("**")
                        .append(" | ocupação: ").append(r.usados()).append("/").append(r.quota()).append(" B")
                        .append(" (reservados: ").append(r.reservados()).append(" B)")
                        .append(" | chunks no catálogo: ").append(chunksNaReplica)
                        .append('\n');
            }
        }

        sb.append("\n**Totais de chunks:**\n");
        sb.append("- `SELADO`: ").append(resumo.totalSelados()).append('\n');
        sb.append("- `DURAVEL`: ").append(resumo.totalDuraveis()).append('\n');
        sb.append("- Subreplicados (< ").append(rAlvo).append(" cópias): ").append(resumo.totalSubreplicados());

        String resposta = sb.toString();
        if (resposta.length() > 2000) {
            event.reply("Estado do arquivo em anexo:")
                    .addFiles(FileUpload.fromData(resposta.getBytes(StandardCharsets.UTF_8), "estado.txt"))
                    .queue();
        } else {
            event.reply(resposta).setAllowedMentions(Collections.emptyList()).queue();
        }
    }

    private void tratarReplicaToken(SlashCommandInteractionEvent event) {
        String token = pubSubHub.gerarToken();
        long minutos = Math.max(1L, Wire.TOKEN_VALIDADE_MS / 60000L);
        String resposta = "Token de uso único (válido durante " + minutos + " min):\n`" + token + "`";
        event.reply(resposta).setEphemeral(true).queue();
    }

    private void tratarReplicaRemover(SlashCommandInteractionEvent event) {
        OptionMapping argumento = event.getOption("id");
        if (argumento == null || argumento.getAsString().isBlank()) {
            erro(event, "O identificador da réplica não pode estar vazio.");
            return;
        }
        String id = argumento.getAsString().trim();
        try {
            boolean removida = pubSubHub.removerReplica(id);
            replicaRegistry.removerReplica(id);
            if (removida) {
                arquivoLog.registarEvento("REPLICA-REMOVIDA", id);
                event.reply("Réplica `" + id + "` revogada, desligada e excluída da colocação.")
                        .setAllowedMentions(Collections.emptyList())
                        .queue();
            } else {
                event.reply("Réplica `" + id + "` não estava registada em replicas.txt (removida do registo em memória, se existia).")
                        .setAllowedMentions(Collections.emptyList())
                        .queue();
            }
        } catch (Exception e) {
            erro(event, "Falha ao remover a réplica " + id + ": " + e.getMessage());
        }
    }

    private boolean temPapelAdmin(SlashCommandInteractionEvent event) {
        if (event.getMember() == null) {
            return false;
        }
        // Ter permissões de administrador do servidor não substitui este papel.
        for (Role papel : event.getMember().getRoles()) {
            if ("admin-arquivo".equals(papel.getName())) {
                return true;
            }
        }
        return false;
    }

    private void tratarConfig(SlashCommandInteractionEvent event) {
        if (!"r".equals(event.getSubcommandName())) {
            erro(event, "Usa /config r com o argumento n.");
            return;
        }
        OptionMapping argumento = event.getOption("n");
        if (argumento == null || argumento.getAsLong() < 1) {
            erro(event, "O fator de replicação n deve ser um inteiro positivo.");
            return;
        }
        long n = argumento.getAsLong();
        event.reply("/config r recebido: n=" + n + " — ainda não implementado.").queue();
    }

    private void tratarRajada(SlashCommandInteractionEvent event) {
        OptionMapping argumentoN = event.getOption("n");
        OptionMapping argumentoIntervalo = event.getOption("intervaloms");
        if (argumentoN == null || argumentoIntervalo == null) {
            erro(event, "Indica n e intervaloms.");
            return;
        }
        long n = argumentoN.getAsLong();
        long intervaloMs = argumentoIntervalo.getAsLong();
        if (n < 1 || intervaloMs < 0) {
            erro(event, "n deve ser positivo e intervaloms não pode ser negativo.");
            return;
        }
        event.reply("A iniciar rajada de " + n + " registos sintéticos (intervalo=" + intervaloMs + " ms)...").queue();

        String autor = event.getUser().getName();
        String canal = event.getChannel().getName();

        new Thread(() -> {
            try {
                long lsnInicial = 0;
                long lsnFinal = 0;
                for (int i = 1; i <= n; i++) {
                    String texto = "Registo sintetico #" + i + " de " + n;
                    Registo r = arquivoLog.registar("rajada:" + autor, canal, texto);
                    if (i == 1) lsnInicial = r.getLsn();
                    if (i == n) lsnFinal = r.getLsn();
                    if (intervaloMs > 0 && i < n) {
                        try {
                            Thread.sleep(intervaloMs);
                        } catch (InterruptedException ignored) { }
                    }
                }
                event.getChannel().sendMessage("Rajada concluída com sucesso: " + n + " registos gravados (LSN "
                        + lsnInicial + ".." + lsnFinal + ").").queue();
            } catch (Exception e) {
                event.getChannel().sendMessage("Erro durante a execução da rajada: " + e.getMessage()).queue();
            }
        }, "rajada-worker").start();
    }

    private void erro(SlashCommandInteractionEvent event, String mensagem) {
        event.reply("Erro: " + mensagem).setEphemeral(true).queue();
    }
}
