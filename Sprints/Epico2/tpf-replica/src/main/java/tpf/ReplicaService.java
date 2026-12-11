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
    private static final boolean ACK_ANTES_DE_GRAVAR = Boolean.getBoolean("tpf.falha.ackAntesDeGravar");
    private static final long FALHA_ACK_PAUSA_MS = duracao("tpf.falha.ackPausa", 1_000);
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
            String[] pub = mensagem.split(";", 3);
            if (!foiAutenticada || pub.length != 3 || !pub[0].equals("PUB"))
                throw new IOException("Mensagem inesperada");
            if (pub[1].equals("tpf-r-" + id)) {
                processarPedido(pub[2]);
            } else if (pub[1].equals("tpf-ctl")) {
                if (pub[2].startsWith("MANIFESTO?;") || pub[2].startsWith("INVENTARIO?;"))
                    processarPedido(pub[2]);
            } else {
                throw new IOException("Tópico inesperado");
            }
        }

        @Override public synchronized CompletionStage<?> onPong(WebSocket ws, ByteBuffer dados) {
            if (encerrada) return null;
            try {
                if (pingDaProva != null && dados.equals(ByteBuffer.wrap(pingDaProva))) {
                    pingDaProva = null;
                    foiAutenticada = true;
                    enviar("SUB;tpf-r-" + id);
                    enviar("SUB;tpf-ctl");
                    enviarInventario("0");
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

        private void processarPedido(String mensagem) throws InterruptedException {
            String[] c = mensagem.split(";", -1);
            try {
                switch (c[0]) {
                    case "STORE" -> {
                        verificarCampos(c, 4);
                        processarStore(c[1], c[2], c[3]);
                    }
                    case "FETCH" -> {
                        verificarCampos(c, 3);
                        enviarChunk(pedido(c[1]), c[2]);
                    }
                    case "DELETE" -> {
                        verificarCampos(c, 2);
                        if (storage.delete(c[1])) registar("REMOVIDO", c[1]);
                    }
                    case "MANIFESTO" -> storage.guardarManifesto(mensagem);
                    case "MANIFESTO?" -> {
                        verificarCampos(c, 2);
                        String pedido = pedido(c[1]);
                        String manifesto = storage.manifesto();
                        if (manifesto != null) publicar(manifesto + ";" + pedido);
                    }
                    case "INVENTARIO?" -> {
                        verificarCampos(c, 2);
                        enviarInventario(pedido(c[1]));
                    }
                    case "POSSE?" -> {
                        verificarCampos(c, 6);
                        String pedido = pedido(c[1]);
                        byte[] nonce = Base64.getDecoder().decode(c[5]);
                        byte[] prova = storage.provar(c[2], Integer.parseInt(c[3]), Integer.parseInt(c[4]), nonce);
                        if (prova != null) publicar("POSSE;" + id + ";" + pedido + ";" + b64(prova));
                    }
                    default -> throw new IOException("Pedido desconhecido");
                }
            } catch (IOException | IllegalArgumentException e) {
                registar("ERRO", c[0] + ": " + e.getMessage());
            }
        }

        private void processarStore(String chunk, String header, String cifra) throws IOException, InterruptedException {
            String ack = "ACK;" + id + ";" + chunk + ";" + chunk;
            if (ACK_ANTES_DE_GRAVAR) {
                publicar(ack);
                registar("ACK_ANTES_DE_GRAVAR", chunk);
                Thread.sleep(FALHA_ACK_PAUSA_MS);
            }
            var resultado = storage.store(chunk, header, cifra);
            if (resultado == ReplicaStorage.Resultado.QUOTA) {
                registar("QUOTA", chunk);
                return;
            }
            registar("STORE", chunk + " " + resultado);
            if (!ACK_ANTES_DE_GRAVAR) publicar(ack);
        }

        private void enviarInventario(String pedido) throws IOException {
            var chunks = storage.inventario();
            publicar("INVENTARIO;" + id + ";" + pedido + ";" + chunks.size() + ";" + String.join(",", chunks));
        }

        private void enviarChunk(String pedido, String idChunk) throws IOException {
            var chunk = storage.fetch(idChunk);
            if (chunk == null) return;
            var header = ReplicaStorage.metadados(chunk.header());
            String versao = header.getProperty("keyVersion", "0");
            String salt = header.getProperty("salt", "");
            String nonce = header.getProperty("nonce", "");
            publicar("DATA;" + id + ";" + pedido + ";" + idChunk + ";"
                    + semSeparadores(versao, "0") + ";" + semSeparadores(salt, "") + ";"
                    + semSeparadores(nonce, "") + ";" + b64(chunk.cifra()) + ";" + b64(chunk.header()));
        }

        private synchronized void heartbeat() {
            if (!foiAutenticada || encerrada) return;
            long versao = 0;
            try {
                versao = storage.versaoManifesto();
            } catch (IOException e) {
                registar("ERRO", "Leitura da versão do manifesto: " + e.getMessage());
            }
            publicar("HB;" + id + ";" + storage.bytesUsed() + ";" + quota + ";" + versao);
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

    private static void verificarCampos(String[] campos, int esperados) throws IOException {
        if (campos.length != esperados) throw new IOException("Número de campos inválido");
    }

    private static String pedido(String pedido) throws IOException {
        if (!pedido.matches("[A-Za-z0-9_-]{1,100}")) throw new IOException("Pedido inválido");
        return pedido;
    }

    private static String semSeparadores(String campo, String padrao) {
        return campo.indexOf(';') < 0 && campo.indexOf('\r') < 0 && campo.indexOf('\n') < 0
                ? campo : padrao;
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
