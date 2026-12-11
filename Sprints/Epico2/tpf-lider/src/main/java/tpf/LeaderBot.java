package tpf;

import java.io.IOException;
import java.util.Collections;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.nio.file.Path;
import java.nio.file.Files;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;

public class LeaderBot extends ListenerAdapter {

    private static final String GUILD_ID = "1570860151370547262";
    private static final String CANAL_ARQUIVO = "arquivo";
    private static final String PAPEL_ADMIN = "admin-arquivo";
    private final RegistoLocal registoLocal;
    private final SeladorChunks selador;
    private final ChunkDispatcher replicacao;
    private final java.util.concurrent.ExecutorService rajadas = java.util.concurrent.Executors.newSingleThreadExecutor();

    private final java.util.concurrent.ExecutorService leituras = java.util.concurrent.Executors.newSingleThreadExecutor();

    public LeaderBot(RegistoLocal registoLocal, SeladorChunks selador, ChunkDispatcher replicacao) {
        this.registoLocal = registoLocal;
        this.selador = selador;
        this.replicacao = replicacao;
    }

    public static void main(String[] args) {
        String token = System.getenv("DISCORD_TOKEN");

        if (token == null || token.isBlank()) {
            System.err.println("Erro: variável DISCORD_TOKEN não definida.");
            return;
        }

        Path pasta = Path.of(".");
        Path chave = pasta.resolve("master.key");
        Path catalogo = pasta.resolve("catalogo.txt");
        Path log = pasta.resolve("registos.log");
        // Um log de E2-02 ainda pode existir sem catálogo nem registo de réplicas.
        boolean restaurar = Files.exists(chave) && Files.notExists(catalogo)
                && (Files.exists(pasta.resolve("replicas.txt")) || Files.notExists(log));

        try (ChunkDispatcher replicacao = new ChunkDispatcher(pasta, Wire.PORTO)) {
            replicacao.prepararManutencao();
            replicacao.iniciarHub();
            if (restaurar) {
                System.out.println("À espera dos manifestos das réplicas para reconstruir o arquivo.");
                replicacao.recuperarTudo();
            } else if (Files.notExists(catalogo)) {
                Files.createFile(catalogo);
            }
            try (SeladorChunks selador = new SeladorChunks(log, pasta.resolve("selados"), chave)) {
                RegistoLocal registo = new RegistoLocal(log);
                LeaderBot bot = new LeaderBot(registo, selador, replicacao);
                replicacao.configurarSelador(selador);
                replicacao.iniciarDistribuicao();
                replicacao.iniciarManutencao();
                selador.iniciar();
                bot.ligarDiscord(token);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Inicialização interrompida.");
        } catch (Exception e) {
            System.err.println("Erro ao iniciar o bot: " + e.getMessage());
        }
    }

    private void ligarDiscord(String token) throws InterruptedException {
        JDA jda = JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT)
                .addEventListeners(this)
                .build();
        Thread encerrar = new Thread(() -> {
            jda.shutdownNow();
            rajadas.shutdownNow();
            leituras.shutdownNow();
            selador.close();
            replicacao.close();
        }, "encerrar-lider");
        Runtime.getRuntime().addShutdownHook(encerrar);
        try {
            jda.awaitReady();
            Guild guild = jda.getGuildById(GUILD_ID);
            if (guild == null) {
                System.err.println("Erro: servidor Discord não encontrado.");
                return;
            }
            System.out.println("Bot ligado ao Discord.");
            while (!jda.awaitShutdown(1, TimeUnit.DAYS)) { }
        } finally {
            rajadas.shutdownNow();
            leituras.shutdownNow();
            jda.shutdownNow();
            try {
                Runtime.getRuntime().removeShutdownHook(encerrar);
            } catch (IllegalStateException ignored) {
                // A JVM já está a executar os hooks.
            }
        }
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        if (!event.isFromGuild() || !GUILD_ID.equals(event.getGuild().getId())) {
            event.reply("Este comando só está disponível no servidor de teste.")
                    .setEphemeral(true).queue();
            return;
        }

        switch (event.getName()) {
            case "registar" -> tratarRegistar(event);

            case "estado" -> tratarEstado(event);

            case "config" -> tratarConfig(event);
            case "recuperar" -> tratarRecuperar(event);
            case "replica-token" -> tratarReplicaToken(event);
            case "replica-remover" -> tratarReplicaRemover(event);
            case "rajada" -> tratarRajada(event);

            default -> event.reply("Comando desconhecido.")
                    .setEphemeral(true).queue();
        }
    }

    private void tratarRegistar(SlashCommandInteractionEvent event) {
        OptionMapping opcao = event.getOption("texto");
        String texto = opcao == null ? "" : opcao.getAsString().trim();

        if (texto.isBlank() || texto.length() > 1500) {
            event.reply("O texto deve ter entre 1 e 1500 caracteres.")
                    .setEphemeral(true).queue();
            return;
        }

        // A operação pode bloquear durante fsync: adiamos a resposta ao Discord.
        event.deferReply(true).queue(hook -> {
            try {
                long lsn = registoLocal.acrescentar(
                        event.getUser().getId(),
                        event.getChannel().getName(), texto);
                try { selador.verificarAposRegisto(); } catch (Exception x) { System.err.println("Selagem: " + x); }
                hook.editOriginal("Registo guardado localmente. LSN=" + lsn).queue();
            } catch (IOException e) {
                System.err.println("Erro a persistir registo: " + e.getMessage());
                hook.editOriginal("Erro ao guardar o registo localmente.").queue();
            }
        });
    }

    private void tratarConfig(SlashCommandInteractionEvent event) {
        if (!autorizarAdmin(event)) return;

        OptionMapping opcao = event.getOption("n");

        if (!"r".equals(event.getSubcommandName()) || opcao == null) {
            event.reply("Indica o fator de replicação com /config r.").setEphemeral(true).queue();
            return;
        }

        try {
            int r = Math.toIntExact(opcao.getAsLong());
            replicacao.configurarR(r);
            event.reply("R atualizado para " + r + ". A reconciliação ajusta as cópias.")
                    .setEphemeral(true).queue();
        } catch (ArithmeticException | IllegalArgumentException e) {
            event.reply("Fator inválido. Escolhe um valor entre " + Wire.W_MIN + " e 16777216.")
                    .setEphemeral(true).queue();
        }
    }

    private void tratarRecuperar(SlashCommandInteractionEvent event) {
        OptionMapping inicio = event.getOption("de");
        OptionMapping fim = event.getOption("ate");

        if (inicio == null || fim == null) {
            event.reply("Indica os limites de e ate.")
                    .setEphemeral(true).queue();
            return;
        }

        long de = inicio.getAsLong();
        long ate = fim.getAsLong();

        if (de < 1 || ate < de) {
            event.reply("Intervalo inválido: de deve ser positivo e não pode ser maior que ate.")
                    .setEphemeral(true).queue();
            return;
        }

        event.deferReply(true).queue(hook -> leituras.execute(() -> {
            try {
                var resultado = replicacao.recuperar(de, ate);
                String resumo = "Registos: " + resultado.registos().size()
                        + "\nRéplicas usadas: " + String.join(", ", resultado.replicasUsadas())
                        + "\nFalhas de integridade: " + resultado.falhasIntegridade().size()
                        + "\nIntervalos LSN em falta: " + resultado.emFalta().size();
                StringBuilder detalhes = new StringBuilder();
                for (String falha : resultado.falhasIntegridade()) detalhes.append("INTEGRIDADE ").append(falha).append('\n');
                for (var intervalo : resultado.emFalta())
                    detalhes.append("Em falta: ").append(intervalo.de()).append("–").append(intervalo.ate()).append('\n');
                for (Registo registo : resultado.registos())
                    detalhes.append(registo.lsn()).append(" · ").append(registo.texto()).append('\n');

                if (resumo.length() + detalhes.length() + 2 <= 2_000) {
                    hook.editOriginal(resumo + "\n\n" + detalhes)
                            .setAllowedMentions(Collections.emptyList()).queue();
                } else {
                    hook.editOriginal(resumo).setAttachments(FileUpload.fromData(
                            detalhes.toString().getBytes(StandardCharsets.UTF_8), "recuperacao.txt")).queue();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                hook.editOriginal("Leitura interrompida.").queue();
            } catch (Exception e) {
                hook.editOriginal("A recuperação falhou. Consulta os eventos do líder.").queue();
                System.err.println("Recuperação parcial: " + e);
            }
        }));
    }

    private void tratarReplicaToken(SlashCommandInteractionEvent event) {
        if (!autorizarAdmin(event)) return;

        event.reply("Token de uso único: `" + replicacao.gerarToken() + "`")
                .setEphemeral(true)
                .queue();
    }

    private void tratarReplicaRemover(SlashCommandInteractionEvent event) {
        if (!autorizarAdmin(event)) return;
        OptionMapping opcao = event.getOption("id");
        String id = opcao == null ? "" : opcao.getAsString().trim();
        if (!Wire.idReplicaValido(id)) {
            event.reply("Usa um identificador de 1 a 100 letras ASCII, algarismos, hífens ou sublinhados.")
                    .setEphemeral(true).queue();
            return;
        }
        event.deferReply(true).queue(hook -> replicacao.removerReplica(id).whenComplete((removida, erro) -> {
            String resposta = erro != null ? "Erro ao revogar a réplica."
                    : removida ? "Réplica " + id + " revogada." : "Réplica " + id + " desconhecida.";
            hook.editOriginal(resposta).setAllowedMentions(Collections.emptyList()).queue();
        }));
    }

    private void tratarEstado(SlashCommandInteractionEvent event) {
        String estado = replicacao.estado();
        if (estado.length() <= 2_000) {
            event.reply(estado).setAllowedMentions(Collections.emptyList()).queue();
        } else {
            event.replyFiles(FileUpload.fromData(estado.getBytes(StandardCharsets.UTF_8), "estado.txt")).queue();
        }
    }

    private void tratarRajada(SlashCommandInteractionEvent event) {
        if (!autorizarAdmin(event)) return;
        OptionMapping quantidade = event.getOption("n");
        OptionMapping intervalo = event.getOption("intervaloms");
        if (quantidade == null || intervalo == null || quantidade.getAsLong() < 1
                || quantidade.getAsLong() > 10_000 || intervalo.getAsLong() < 0
                || intervalo.getAsLong() > 60_000) {
            event.reply("Indica n entre 1 e 10000 e intervaloMs entre 0 e 60000.")
                    .setEphemeral(true).queue();
            return;
        }
        int n = (int) quantidade.getAsLong();
        long pausa = intervalo.getAsLong();
        String autor = event.getUser().getId();
        String canal = event.getChannel().getName();
        event.deferReply(true).queue(hook -> rajadas.execute(() -> {
            long ultimo = -1;
            int criados = 0;
            try {
                for (int i = 0; i < n; i++) {
                    // Texto suficientemente grande para demonstrar selagem por tamanho em /rajada 500 0.
                    String texto = "RAJADA " + (i + 1) + "/" + n + " " + "x".repeat(220);
                    ultimo = registoLocal.acrescentar(autor, canal, texto);
                    criados++;
                    selador.verificarAposRegisto();
                    if (pausa != 0 && i + 1 < n) Thread.sleep(pausa);
                }
                hook.editOriginal("Rajada concluída: " + criados + " registos duráveis; último LSN=" + ultimo).queue();
            } catch (Exception e) {
                if (e instanceof InterruptedException) Thread.currentThread().interrupt();
                hook.editOriginal("Rajada interrompida após " + criados + " registos; último LSN=" + ultimo).queue();
                System.err.println("Erro /rajada: " + e);
            }
        }));
    }

    private boolean autorizarAdmin(SlashCommandInteractionEvent event) {
        boolean autorizado = event.getMember() != null
                && event.getMember().getRoles().stream()
                .anyMatch(role -> PAPEL_ADMIN.equals(role.getName()));

        if (!autorizado) {
            event.reply("Sem permissão: é necessário o papel admin-arquivo.")
                    .setEphemeral(true).queue();
        }

        return autorizado;
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (!event.isFromGuild()
                || event.getAuthor().isBot()
                || event.isWebhookMessage()) {
            return;
        }

        if (!GUILD_ID.equals(event.getGuild().getId())
                || !CANAL_ARQUIVO.equals(event.getChannel().getName())) {
            return;
        }

        System.out.println("Mensagem em #arquivo de "
                + event.getAuthor().getName()
                + ": "
                + event.getMessage().getContentRaw());

        try {
            long lsn = registoLocal.acrescentar(
                    event.getAuthor().getId(),
                    event.getChannel().getName(),
                    event.getMessage().getContentRaw());
            try { selador.verificarAposRegisto(); } catch (Exception x) { System.err.println("Selagem: " + x); }
            event.getChannel().sendMessage(
                    "Registo guardado localmente. LSN=" + lsn).queue();
        } catch (IOException e) {
            System.err.println("Erro a persistir mensagem: " + e.getMessage());
            event.getChannel().sendMessage("Erro ao guardar a mensagem.").queue();
        }
    }
}
