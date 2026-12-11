package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

public final class PubSubHub extends WebSocketServer {
    private enum EstadoLigacao { NOVA, DESAFIADA, AUTENTICADA }

    private static final class Sessao {
        EstadoLigacao estado = EstadoLigacao.NOVA;
        String id;
        String chave;
        String token;
        long ultimoPing;
        String nonce;
        final Set<String> subscricoes = new HashSet<>();
    }

    private final SecureRandom aleatorio = new SecureRandom();
    private final Map<WebSocket, Sessao> sessoes = new HashMap<>();
    private final Map<String, String> chaves = new TreeMap<>();
    private final Map<String, Long> tokens = new HashMap<>();
    private final Path ficheiro;
    private final ReplicaRegistry registry;
    private final EventosLider eventos;
    private final BiConsumer<String, String> receberNoLider;
    private final CompletableFuture<Void> pronto = new CompletableFuture<>();

    public PubSubHub(int porto, Path ficheiro, ReplicaRegistry registry, EventosLider eventos,
                     BiConsumer<String, String> receberNoLider) throws IOException {
        super(porto == 0 ? new InetSocketAddress("127.0.0.1", 0) : new InetSocketAddress(porto));
        this.ficheiro = ficheiro.toAbsolutePath();
        this.registry = registry;
        this.eventos = eventos;
        this.receberNoLider = receberNoLider;
        carregarChaves();
        setReuseAddr(true);
    }

    private void carregarChaves() throws IOException {
        if (!Files.exists(ficheiro)) return;
        for (String linha : Files.readAllLines(ficheiro)) {
            String[] c = linha.split(";", -1);
            try {
                if (c.length != 2 || !Wire.idReplicaValido(c[0]) || chaves.containsKey(c[0]))
                    throw new IllegalArgumentException("Réplica inválida ou duplicada");
                chavePublica(c[1]);
                chaves.put(c[0], c[1]);
                registry.adicionar(c[0]);
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                throw new IOException("Registo de réplicas inválido", e);
            }
        }
    }

    public void esperarArranque() throws Exception {
        pronto.get(10, TimeUnit.SECONDS);
    }

    public synchronized String gerarToken() {
        long agora = System.currentTimeMillis();
        tokens.values().removeIf(validade -> validade <= agora);
        String token;
        do {
            byte[] bytes = new byte[32];
            aleatorio.nextBytes(bytes);
            token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        } while (tokens.containsKey(token));
        tokens.put(token, agora + Wire.TOKEN_VALIDADE_MS);
        return token;
    }

    public synchronized boolean removerReplica(String id) throws IOException {
        if (!chaves.containsKey(id)) return false;
        Map<String, String> atualizadas = new TreeMap<>(chaves);
        atualizadas.remove(id);
        gravarChaves(atualizadas);
        chaves.remove(id);
        registry.remover(id);
        for (var entrada : Map.copyOf(sessoes).entrySet()) {
            if (id.equals(entrada.getValue().id)) {
                sessoes.remove(entrada.getKey());
                entrada.getKey().close(1008, "Chave revogada");
            }
        }
        eventos.registar("REPLICA-REMOVIDA", id);
        return true;
    }

    @Override public synchronized void onOpen(WebSocket conn, ClientHandshake handshake) {
        sessoes.put(conn, new Sessao());
    }

    @Override public synchronized void onClose(WebSocket conn, int code, String reason, boolean remote) {
        sessoes.remove(conn);
    }

    @Override public void onError(WebSocket conn, Exception e) {
        if (conn == null) pronto.completeExceptionally(e);
        eventos.registar("ERRO", "WebSocket " + e.getClass().getSimpleName());
    }

    @Override public void onStart() {
        pronto.complete(null);
        System.out.println("PubSubHub ativo na porta " + getPort());
    }

    @Override public synchronized void onMessage(WebSocket conn, String mensagem) {
        Sessao s = sessoes.get(conn);
        if (s == null) return;
        try {
            switch (s.estado) {
                case NOVA -> receberOla(conn, s, mensagem);
                case DESAFIADA -> verificarProva(conn, s, mensagem);
                case AUTENTICADA -> receberAutenticada(conn, s, mensagem);
            }
        } catch (Exception e) {
            rejeitar(conn, s);
        }
    }

    @Override public synchronized void onMessage(WebSocket conn, java.nio.ByteBuffer mensagem) {
        Sessao sessao = sessoes.get(conn);
        if (sessao != null) rejeitar(conn, sessao);
    }

    private void rejeitar(WebSocket conn, Sessao s) {
        sessoes.remove(conn);
        eventos.registar("ERRO", "Protocolo inválido em " + s.estado + " (" + (s.id == null ? "sem id" : s.id) + ")");
        conn.close(1008, "Protocolo inválido");
    }

    private void receberOla(WebSocket conn, Sessao s, String mensagem) throws GeneralSecurityException {
        String[] c = mensagem.split(";", -1);
        if ((c.length != 2 && c.length != 4) || !"OLA".equals(c[0]) || !Wire.idReplicaValido(c[1]))
            throw new IllegalArgumentException("OLA inválido");
        s.id = c[1];
        String existente = chaves.get(s.id);
        if (existente != null) {
            if (c.length != 2) throw new SecurityException("Réplica já registada");
            s.chave = existente;
        } else {
            if (c.length != 4 || !tokenValido(c[3])) throw new SecurityException("Token inválido");
            chavePublica(c[2]);
            s.chave = c[2];
            s.token = c[3];
        }
        byte[] bytes = new byte[32];
        aleatorio.nextBytes(bytes);
        s.nonce = Base64.getEncoder().encodeToString(bytes);
        s.estado = EstadoLigacao.DESAFIADA;
        conn.send("DESAFIO;" + s.nonce);
    }

    private void verificarProva(WebSocket conn, Sessao s, String mensagem)
            throws GeneralSecurityException, IOException {
        String nonce = s.nonce;
        s.nonce = null;
        String[] c = mensagem.split(";", -1);
        if (c.length != 3 || !"PROVA".equals(c[0]) || !s.id.equals(c[1]))
            throw new SecurityException("PROVA inválida");
        Signature assinatura = Signature.getInstance("Ed25519");
        assinatura.initVerify(chavePublica(s.chave));
        assinatura.update(("tpf-registo|" + s.id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
        if (!assinatura.verify(Base64.getDecoder().decode(c[2]))) throw new SecurityException("PROVA inválida");
        if (s.token != null) {
            if (chaves.containsKey(s.id) || !tokenValido(s.token)) throw new SecurityException("Registo expirado");
            Map<String, String> atualizadas = new TreeMap<>(chaves);
            atualizadas.put(s.id, s.chave);
            gravarChaves(atualizadas);
            chaves.put(s.id, s.chave);
            tokens.remove(s.token);
            s.token = null;
            registry.adicionar(s.id);
            eventos.registar("REPLICA-REGISTADA", s.id);
        } else if (!s.chave.equals(chaves.get(s.id))) {
            throw new SecurityException("Chave revogada");
        }
        for (var entrada : Map.copyOf(sessoes).entrySet()) {
            Sessao antiga = entrada.getValue();
            if (antiga != s && antiga.estado == EstadoLigacao.AUTENTICADA && s.id.equals(antiga.id)) {
                sessoes.remove(entrada.getKey());
                entrada.getKey().close(1008, "Nova ligação");
            }
        }
        s.estado = EstadoLigacao.AUTENTICADA;
    }

    private void receberAutenticada(WebSocket conn, Sessao s, String mensagem) {
        String[] c = mensagem.split(";", 3);
        if (c.length == 2 && "SUB".equals(c[0])
                && (Wire.topicoReplica(s.id).equals(c[1]) || Wire.TOPICO_CONTROLO.equals(c[1]))) {
            s.subscricoes.add(c[1]);
            return;
        }
        if (c.length != 3 || !"PUB".equals(c[0]) || !Wire.TOPICO_LIDER.equals(c[1]))
            throw new SecurityException("Tópico ou mensagem inválida");
        String[] dados = c[2].split(";", -1);
        switch (dados[0]) {
            case "ACK" -> receberNoLider.accept(s.id, c[2]);
            case "HB" -> {
                if ((dados.length != 4 && dados.length != 5) || !s.id.equals(dados[1]))
                    throw new SecurityException("HB inválido");
                for (int i = 2; i < dados.length; i++) {
                    if (Long.parseLong(dados[i]) < 0) throw new IllegalArgumentException("HB inválido");
                }
                receberNoLider.accept(s.id, c[2]);
                if (dados.length == 5) medirLatencia(conn, s);
            }
            case "INVENTARIO" -> {
                if ((dados.length != 3 && dados.length != 5) || !s.id.equals(dados[1]))
                    throw new SecurityException("Inventário inválido");
                String lista = dados[dados.length - 1];
                String[] ids = lista.isEmpty() ? new String[0] : lista.split(",", -1);
                if (dados.length == 5 && Integer.parseInt(dados[3]) != ids.length)
                    throw new IllegalArgumentException("Contagem do inventário inválida");
                for (String id : ids) {
                    if (!Wire.idChunkValido(id)) throw new IllegalArgumentException("Chunk inválido");
                }
                receberNoLider.accept(s.id, c[2]);
            }
            case "DATA", "POSSE" -> {
                if (dados.length < 2 || !s.id.equals(dados[1]))
                    throw new SecurityException("Identidade da réplica inválida");
                receberNoLider.accept(s.id, c[2]);
            }
            case "MANIFESTO" -> receberNoLider.accept(s.id, c[2]);
            default -> throw new IllegalArgumentException("Publicação desconhecida");
        }
    }

    private void medirLatencia(WebSocket conn, Sessao sessao) {
        sessao.ultimoPing = System.nanoTime();
        var dados = java.nio.ByteBuffer.allocate(Long.BYTES).putLong(sessao.ultimoPing);
        dados.flip();
        var ping = new org.java_websocket.framing.PingFrame();
        ping.setPayload(dados);
        conn.sendFrame(ping);
    }

    @Override public synchronized void onWebsocketPong(WebSocket conn, org.java_websocket.framing.Framedata pong) {
        Sessao sessao = sessoes.get(conn);
        var dados = pong.getPayloadData().asReadOnlyBuffer();
        if (sessao != null && sessao.estado == EstadoLigacao.AUTENTICADA
                && dados.remaining() == Long.BYTES && dados.getLong() == sessao.ultimoPing) {
            long millis = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sessao.ultimoPing);
            receberNoLider.accept(sessao.id, "RTT;" + millis);
        }
    }

    public synchronized boolean publish(String topico, String mensagem) {
        boolean entregue = false;
        for (var entrada : sessoes.entrySet()) {
            WebSocket conn = entrada.getKey();
            Sessao s = entrada.getValue();
            if (s.estado == EstadoLigacao.AUTENTICADA && s.subscricoes.contains(topico) && conn.isOpen()) {
                try {
                    conn.send("PUB;" + topico + ";" + mensagem);
                    entregue = true;
                } catch (org.java_websocket.exceptions.WebsocketNotConnectedException e) {
                    // A ligação pode fechar entre isOpen() e send().
                }
            }
        }
        return entregue;
    }

    private boolean tokenValido(String token) {
        return tokens.getOrDefault(token, 0L) > System.currentTimeMillis();
    }

    private static PublicKey chavePublica(String base64) throws GeneralSecurityException {
        return KeyFactory.getInstance("Ed25519").generatePublic(
                new X509EncodedKeySpec(Base64.getDecoder().decode(base64)));
    }

    private void gravarChaves(Map<String, String> atualizadas) throws IOException {
        StringBuilder texto = new StringBuilder();
        atualizadas.forEach((id, chave) -> texto.append(id).append(';').append(chave).append('\n'));
        EscritaAtomica.gravar(ficheiro, texto.toString());
    }
}
