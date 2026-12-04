package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyPair;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

public final class ReplicaService {
    private static final long HB_MS = duracao("tpf.periodo.hb.ms", 2_000);
    private static final long BACKOFF_MIN = duracao("tpf.backoff.min.ms", 1_000);
    private static final long BACKOFF_MAX = duracao("tpf.backoff.max.ms", 30_000);
    private static final int MENSAGEM_MAX = 48 * 1024 * 1024;

    private final String id;
    private final URI url;
    private final long quota;
    private final Path pasta;
    private final Path eventos;
    private String token;
    private boolean tentarRegisto;
    private KeyPair chaves;
    private ReplicaStorage storage;
    private volatile Ligacao atual;

    public ReplicaService(String id, String url, long quota, String token) {
        this(id, url, quota, token, Path.of("."));
    }

    ReplicaService(String id, String url, long quota, String token, Path base) {
        if (!id.matches("[A-Za-z0-9_-]{1,100}") || quota < 0) throw new IllegalArgumentException("ID ou quota inválidos");
        this.url = URI.create(url);
        if (!"ws".equals(this.url.getScheme()) && !"wss".equals(this.url.getScheme()))
            throw new IllegalArgumentException("Usa um URL ws ou wss");
        if (BACKOFF_MIN > BACKOFF_MAX) throw new IllegalArgumentException("Intervalo de backoff inválido");
        this.id = id;
        this.quota = quota;
        this.token = token;
        tentarRegisto = token != null;
        pasta = base.resolve("dados-" + id);
        eventos = base.resolve("eventos-" + id + ".txt");
    }

    public void run() throws Exception {
        Files.createDirectories(pasta);
        try (FileChannel canal = FileChannel.open(pasta.resolve(".replica.lock"), StandardOpenOption.CREATE,
                     StandardOpenOption.WRITE);
             var lock = canal.tryLock()) {
            if (lock == null) throw new IOException("A réplica já está em execução");
            chaves = ReplicaKeys.carregarOuCriar(pasta);
            storage = new ReplicaStorage(pasta, quota);
            executar();
        }
    }

    private void executar() throws InterruptedException {
        var timer = Executors.newSingleThreadScheduledExecutor();
        HttpClient client = HttpClient.newHttpClient();
        long backoff = BACKOFF_MIN;
        timer.scheduleWithFixedDelay(() -> {
            Ligacao ligacao = atual;
            if (ligacao != null) ligacao.heartbeat();
        }, HB_MS, HB_MS, TimeUnit.MILLISECONDS);
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Ligacao ligacao = new Ligacao(tentarRegisto ? token : null);
                atual = ligacao;
                var ligacaoPendente = client.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10))
                        .buildAsync(url, ligacao);
                try {
                    ligacaoPendente.get(10, TimeUnit.SECONDS);
                    if (!ligacao.autenticacao.await(10, TimeUnit.SECONDS))
                        throw new TimeoutException("Tempo de autenticação excedido");
                    ligacao.fim.await();
                } catch (ExecutionException | TimeoutException e) {
                    registar("ERRO", "Falha na ligação: " + e.getClass().getSimpleName());
                } finally {
                    ligacaoPendente.cancel(true);
                    ligacao.fechar();
                    atual = null;
                    registar("DESLIGADO", "");
                }
                if (ligacao.foiAutenticada) {
                    token = null;
                    backoff = BACKOFF_MIN;
                }
                // O hub pode ter gravado a chave antes de a ligação cair.
                tentarRegisto = token != null && !tentarRegisto;
                registar("RELIGAR", Long.toString(backoff));
                Thread.sleep(backoff);
                backoff = Math.min(BACKOFF_MAX, 2 * backoff);
            }
        } finally {
            timer.shutdownNow();
        }
    }

    private final class Ligacao implements WebSocket.Listener {
        final CountDownLatch autenticacao = new CountDownLatch(1);
        final CountDownLatch fim = new CountDownLatch(1);
        final String tokenRegisto;
        final StringBuilder fragmentos = new StringBuilder();
        private WebSocket socket;
        private CompletableFuture<WebSocket> ultimoEnvio;
        private boolean encerrada;
        private byte[] pingDaProva;
        private boolean foiAutenticada;

        Ligacao(String tokenRegisto) {
            this.tokenRegisto = tokenRegisto;
        }

        @Override public synchronized void onOpen(WebSocket ws) {
            if (encerrada) {
                ws.abort();
                return;
            }
            socket = ws;
            ultimoEnvio = CompletableFuture.completedFuture(ws);
            String ola = "OLA;" + id;
            if (tokenRegisto != null) ola += ";" + b64(chaves.getPublic().getEncoded()) + ";" + tokenRegisto;
            enviar(ola);
            ws.request(1);
        }

        @Override public synchronized CompletionStage<?> onText(WebSocket ws, CharSequence texto, boolean ultimo) {
            if (encerrada) return null;
            try {
                if (texto.length() > MENSAGEM_MAX - fragmentos.length()) throw new IOException("Mensagem demasiado grande");
                fragmentos.append(texto);
                if (ultimo) {
                    String mensagem = fragmentos.toString();
                    fragmentos.setLength(0);
                    receber(mensagem);
                }
                ws.request(1);
            } catch (Exception e) {
                erroMensagem(e);
            }
            return null;
        }

        private void receber(String mensagem) throws Exception {
            if (pingDaProva == null && !foiAutenticada && mensagem.startsWith("DESAFIO;")) {
                String nonce = mensagem.substring("DESAFIO;".length());
                byte[] nonceBytes = Base64.getDecoder().decode(nonce);
                if (nonceBytes.length != 32) throw new IOException("Desafio inválido");
                Signature assinatura = Signature.getInstance("Ed25519");
                assinatura.initSign(chaves.getPrivate());
                assinatura.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
                pingDaProva = nonceBytes;
                enviar("PROVA;" + id + ";" + b64(assinatura.sign()));
                // O ping segue a PROVA na mesma fila de envio WebSocket.
                enfileirar(ws -> ws.sendPing(ByteBuffer.wrap(nonceBytes)));
                return;
            }
            if (foiAutenticada && mensagem.startsWith("PUB;tpf-r-" + id + ";STORE;")) {
                processarStore(mensagem.split(";", -1));
                return;
            }
            if (foiAutenticada && mensagem.startsWith("PUB;tpf-ctl;")) return;
            throw new IOException("Mensagem inesperada");
        }

        @Override public synchronized CompletionStage<?> onPong(WebSocket ws, ByteBuffer dados) {
            if (encerrada) return null;
            try {
                if (pingDaProva != null && dados.equals(ByteBuffer.wrap(pingDaProva))) {
                    pingDaProva = null;
                    foiAutenticada = true;
                    enviar("SUB;tpf-r-" + id);
                    enviar("SUB;tpf-ctl");
                    publicar("INVENTARIO;" + id + ";" + String.join(",", storage.inventario()));
                    heartbeat();
                    registar("LIGADO", "");
                    autenticacao.countDown();
                }
                ws.request(1);
            } catch (IOException e) {
                erroMensagem(e);
            }
            return null;
        }

        private void erroMensagem(Exception e) {
            registar("ERRO", "Mensagem do hub inválida: " + e.getClass().getSimpleName());
            fechar();
        }

        private void processarStore(String[] c) {
            try {
                if (c.length != 6) throw new IOException("Número de campos inválido");
                String chunk = c[3];
                var resultado = storage.store(chunk, c[4], c[5]);
                if (resultado == ReplicaStorage.Resultado.QUOTA) {
                    registar("QUOTA", chunk);
                    return;
                }
                registar("STORE", chunk + " " + resultado);
                publicar("ACK;" + id + ";" + chunk + ";" + chunk);
            } catch (IOException | IllegalArgumentException e) {
                registar("ERRO", "STORE: " + e.getMessage());
            }
        }

        private synchronized void heartbeat() {
            if (foiAutenticada && !encerrada) publicar("HB;" + id + ";" + storage.bytesUsed() + ";" + quota);
        }

        private void publicar(String mensagem) {
            enviar("PUB;tpf-lider;" + mensagem);
        }

        private void enviar(String mensagem) {
            enfileirar(ws -> ws.sendText(mensagem, true));
        }

        private void enfileirar(Function<WebSocket, CompletableFuture<WebSocket>> envio) {
            ultimoEnvio = ultimoEnvio.thenCompose(envio);
            ultimoEnvio.whenComplete((ws, erro) -> {
                if (erro != null) fechar();
            });
        }

        @Override public CompletionStage<?> onClose(WebSocket ws, int codigo, String motivo) {
            fechar();
            return null;
        }

        @Override public void onError(WebSocket ws, Throwable erro) {
            registar("ERRO", "WebSocket: " + erro.getClass().getSimpleName());
            fechar();
        }

        synchronized void fechar() {
            if (encerrada) return;
            encerrada = true;
            if (socket != null) socket.abort();
            autenticacao.countDown();
            fim.countDown();
        }
    }

    private synchronized void registar(String tipo, String texto) {
        try {
            Files.writeString(eventos, Instant.now() + " " + tipo
                            + (texto.isEmpty() ? "" : " " + texto.replace('\n', ' ').replace('\r', ' ')) + "\n",
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Falha ao gravar evento " + tipo + ": " + e.getMessage());
        }
    }

    private static String b64(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static long duracao(String nome, long padrao) {
        long valor = Long.getLong(nome, padrao);
        if (valor < 1 || valor > 86_400_000) throw new IllegalArgumentException(nome + " inválido");
        return valor;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            return;
        }
        new ReplicaService(args[0], args[1], Long.parseLong(args[2]), args.length == 4 ? args[3] : null).run();
    }
}
