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

public class BotListener extends ListenerAdapter {
    private final ArquivoLog arquivoLog;
    private final Comandos comandos;

    public BotListener(Lider lider) {
        this.arquivoLog = lider.arquivoLog;
        this.comandos = lider.comandos;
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
                || "replica-remover".equals(comando)
                || "rajada".equals(comando);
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

            tratarRecuperar(event, de, ate);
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
        responderTexto(event, comandos.estado(), "estado.txt");
    }

    /**
     * E2-04: /recuperar lê das réplicas (FETCH, verificação do hash, decifra), o que pode demorar
     * alguns segundos: responde logo com "a pensar" (deferReply) e envia o resultado depois.
     */
    private void tratarRecuperar(SlashCommandInteractionEvent event, long de, long ate) {
        event.deferReply().queue();
        new Thread(() -> {
            Recovery.Resultado res = comandos.recuperar(de, ate);
            String cabecalho = "Recuperados LSN " + de + ".." + ate + ": " + res.resumo();
            String corpo = Comandos.formatarRegistos(res.registos());
            String tudo = cabecalho + "\n```\n" + corpo + "```";
            if (tudo.length() <= 1900) {
                event.getHook().sendMessage(tudo).setAllowedMentions(Collections.emptyList()).queue();
            } else {
                String resumo = cabecalho.length() > 1900 ? cabecalho.substring(0, 1900) + "…" : cabecalho;
                event.getHook().sendMessage(resumo + " (registos em anexo)")
                        .addFiles(FileUpload.fromData(corpo.getBytes(StandardCharsets.UTF_8), "recuperados.txt"))
                        .setAllowedMentions(Collections.emptyList())
                        .queue();
            }
        }, "recuperar-" + de + "-" + ate).start();
    }

    private void responderTexto(SlashCommandInteractionEvent event, String texto, String anexo) {
        if (texto.length() > 2000) {
            event.reply("Resposta em anexo:")
                    .addFiles(FileUpload.fromData(texto.getBytes(StandardCharsets.UTF_8), anexo))
                    .queue();
        } else {
            event.reply(texto).setAllowedMentions(Collections.emptyList()).queue();
        }
    }

    private void tratarReplicaToken(SlashCommandInteractionEvent event) {
        String token = comandos.token();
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
            event.reply(comandos.removerReplica(id)).setAllowedMentions(Collections.emptyList()).queue();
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
        event.reply(comandos.configR(n)).queue();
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
        comandos.rajada(n, intervaloMs, autor, canal, msg -> event.getChannel().sendMessage(msg).queue());
    }

    private void erro(SlashCommandInteractionEvent event, String mensagem) {
        event.reply("Erro: " + mensagem).setEphemeral(true).queue();
    }
}
