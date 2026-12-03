package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class E203Check {
    private static Path pasta;
    private static String url;

    public static void main(String[] args) throws Exception {
        if (args.length > 0) {
            switch (args[0]) {
                case "placement" -> medirPlacement();
                case "quorum" -> exigir(Wire.R == 5 && Wire.quorum() == 3, "R=5 requer três ACK");
                default -> throw new IllegalArgumentException(args[0]);
            }
            return;
        }

        System.setProperty("tpf.periodo.hb.ms", "160");
        System.setProperty("tpf.suspeita.ms", "650");
        System.setProperty("tpf.morta.ms", "1200");
        System.setProperty("tpf.ack.timeout.ms", "1400");
        System.setProperty("tpf.max.rondas", "3");
        System.setProperty("tpf.token.validade.ms", "3500");
        System.setProperty("tpf.backoff.min.ms", "100");
        System.setProperty("tpf.backoff.max.ms", "400");

        pasta = Files.createTempDirectory("tpf-e203-check-");
        testarReservas();
        Path log = pasta.resolve("registos.log");
        RegistoLocal registos = new RegistoLocal(log);
        try (SeladorChunks selador = new SeladorChunks(log, pasta.resolve("selados"), pasta.resolve("master.key"));
             ChunkDispatcher lider = new ChunkDispatcher(pasta, 0)) {
            lider.iniciar();
            url = "ws://127.0.0.1:" + lider.porto();
            testarAutenticacao(lider);
            try (Replica a = new Replica("A", lider, 8_000_000);
                 Replica b = new Replica("B", lider, 2_000_000);
                 Replica c = new Replica("C", lider, 4_000_000)) {
                esperar(() -> viva(lider, "A") && viva(lider, "B") && viva(lider, "C"), "3 réplicas vivas");
                for (int i = 0; i < 50; i++) registos.acrescentar("teste", "arquivo", "Texto de ensaio " + i);
                String primeiro = selar(selador, pasta, 50);
                esperarCopias(primeiro, Set.of("A", "B", "C"));
                verificarFicheiros(primeiro, Set.of("A", "B", "C"));
                testarArmazenamento(primeiro);

                try (Prova d = new Prova()) {
                    KeyPair chaveD = chaves();
                    d.iniciar("D", lider.gerarToken(), chaveD);
                    d.enviar(d.prova("D", chaveD));
                    d.enviar("SUB;tpf-r-D");
                    d.enviar("PUB;tpf-lider;HB;D;0;9223372036854775807");
                    esperar(() -> viva(lider, "D"), "réplica D viva para o primeiro STORE");
                    registos.acrescentar("teste", "arquivo", "Ensaio com ACK inválido");
                    String comFalhas = selar(selador, pasta, 51);
                    exigir(d.ler().startsWith("PUB;tpf-r-D;STORE;" + comFalhas + ";"), "D recebe o STORE");
                    d.enviar("PUB;tpf-lider;ACK;D;" + comFalhas + ";" + "0".repeat(64));
                    d.enviar("PUB;tpf-lider;ACK;A;" + comFalhas + ";" + comFalhas);
                    esperarCopias(comFalhas, Set.of("A", "B", "C"));
                    verificarFicheiros(comFalhas, Set.of("A", "B", "C"));
                    exigir(eventos().contains(";ACK-REJEITADO;" + comFalhas + " D formato ou hash inválido")
                            && eventos().contains(";ACK-REJEITADO;" + comFalhas + " D id diverge da ligação")
                            && eventos().contains(";RONDA;" + comFalhas + " 2"), "rejeições e substituição em nova ronda");
                    exigir(lider.removerReplica("D").get(5, TimeUnit.SECONDS), "revogação de D");
                    d.esperarFecho();
                    exigir(!(Files.readString(pasta.resolve("replicas.txt")).contains("D;")), "revogação persistida");
                }

                c.close();
                esperar(() -> lider.estado().contains("C · SUSPEITA"), "C suspeita");
                esperar(() -> lider.estado().contains("C · MORTA"), "C morta");
                try (Replica cReligada = new Replica("C", lider, 4_000_000, null)) {
                    esperar(() -> viva(lider, "C"), "C volta a ligar com as chaves persistidas");
                }
                esperar(() -> lider.estado().contains("C · MORTA"), "C volta a morrer");
                registos.acrescentar("teste", "arquivo", "Duas cópias");
                String duas = selar(selador, pasta, 52);
                esperarCopias(duas, Set.of("A", "B"));
                exigir(entrada(duas).estado() == Catalog.Estado.DURAVEL && entrada(duas).subreplicado(),
                        "duas cópias são duráveis e subreplicadas");

                b.close();
                esperar(() -> lider.estado().contains("B · MORTA"), "B morta");
                registos.acrescentar("teste", "arquivo", "Uma cópia");
                String uma = selar(selador, pasta, 53);
                esperarCopias(uma, Set.of("A"));
                exigir(entrada(uma).estado() == Catalog.Estado.SELADO && entrada(uma).subreplicado(),
                        "uma cópia permanece selada e subreplicada");
                esperar(() -> eventos().contains(";RONDA;" + uma + " " + Wire.MAX_RONDAS), "limite de rondas");
                exigir(eventos().contains(";INVENTARIO;C 2 chunks"), "inventário após religação");

                String catalogo = Files.readString(pasta.resolve("catalogo.txt"));
                lider.close();
                Path eventosA = pasta.resolve("eventos-A.txt");
                esperar(() -> Files.readString(eventosA).contains(" RELIGAR 100")
                        && Files.readString(eventosA).contains(" RELIGAR 200")
                        && Files.readString(eventosA).contains(" RELIGAR 400"), "backoff 100, 200 e 400 ms");
                a.close();
                exigir(Files.readString(pasta.resolve("catalogo.txt")).equals(catalogo)
                        && entrada(primeiro).replicas().equals(Set.of("A", "B", "C")), "catálogo sobrevive ao fecho");
                try (ChunkDispatcher reiniciado = new ChunkDispatcher(pasta, 0)) {
                    reiniciado.iniciar();
                    url = "ws://127.0.0.1:" + reiniciado.porto();
                    try (Replica aReligada = new Replica("A", reiniciado, 8_000_000, null)) {
                        esperar(() -> viva(reiniciado, "A"), "A volta a autenticar após reinício do líder");
                        exigir(reiniciado.estado().contains("DURAVEL: 3")
                                && entrada(uma).estado() == Catalog.Estado.SELADO, "estados restaurados após reinício");
                        registos.acrescentar("teste", "arquivo", "Chunk novo depois do reinício");
                        esperarCopias(selar(selador, pasta, 54), Set.of("A"));
                        exigir(rondas(pasta.resolve("eventos-lider.txt"), uma).size() == Wire.MAX_RONDAS,
                                "o reinício não repete um envio esgotado");
                    }
                }
            }
        }
        testarRetomaRondas(false);
        testarRetomaRondas(true);
        System.out.println("E2-03: autenticação, reservas, quorum, réplicas e reinício validados. Dados em " + pasta);
    }

    private static void testarRetomaRondas(boolean importarHistorico) throws Exception {
        Path dados = Files.createTempDirectory(pasta, "retoma-");
        Path log = dados.resolve("registos.log");
        Path selados = dados.resolve("selados");
        Path eventos = dados.resolve("eventos-lider.txt");
        var chave = chaves();
        String chunk;
        try (SeladorChunks selador = new SeladorChunks(log, selados, dados.resolve("master.key"));
             ChunkDispatcher lider = new ChunkDispatcher(dados, 0)) {
            lider.iniciar();
            url = "ws://127.0.0.1:" + lider.porto();
            try (Prova replica = new Prova()) {
                replica.autenticar("anterior", lider.gerarToken(), chave);
                replica.enviar("SUB;tpf-r-anterior");
                replica.enviar("PUB;tpf-lider;HB;anterior;0;8000000");
                esperar(() -> viva(lider, "anterior"), "réplica da primeira ronda");
                new RegistoLocal(log).acrescentar("teste", "arquivo", "Ronda interrompida antes do ACK");
                chunk = selar(selador, dados, 1);
                exigir(replica.ler().startsWith("PUB;tpf-r-anterior;STORE;" + chunk + ";"), "STORE antes do reinício");
                esperar(() -> Files.readString(eventos).contains(";SUBREPLICADO;" + chunk + " "), "primeira ronda enviada");
            }
        }
        exigir(rondas(eventos, chunk).equals(List.of(1)), "envio interrompido na primeira ronda");
        if (importarHistorico) Files.delete(selados.resolve(chunk + ".rondas"));

        try (ChunkDispatcher lider = new ChunkDispatcher(dados, 0)) {
            lider.iniciar();
            url = "ws://127.0.0.1:" + lider.porto();
            try (Prova replica = new Prova()) {
                replica.autenticar("anterior", null, chave);
                replica.enviar("SUB;tpf-r-anterior");
                esperar(() -> {
                    replica.enviar("PUB;tpf-lider;HB;anterior;0;8000000");
                    String registo = Files.readString(eventos);
                    int ultimaRonda = registo.lastIndexOf(";RONDA;" + chunk + " " + Wire.MAX_RONDAS + "\n");
                    return viva(lider, "anterior") && ultimaRonda >= 0
                            && registo.indexOf(";SUBREPLICADO;" + chunk + " ", ultimaRonda) >= 0;
                }, "rondas restantes feitas após religar a réplica anterior");
                exigir(rondas(eventos, chunk).equals(List.of(1, 2, 3)), "rondas numeradas sem repetir após reinício");
                long stores = Files.readAllLines(eventos).stream()
                        .filter(linha -> linha.endsWith(";STORE;" + chunk + " -> anterior")).count();
                exigir(stores == 1, "o líder não volta a enviar o chunk à réplica já tentada");
            }
        }
    }

    private static List<Integer> rondas(Path eventos, String chunk) throws IOException {
        String marcador = ";RONDA;" + chunk + " ";
        return Files.readAllLines(eventos).stream()
                .filter(linha -> linha.contains(marcador))
                .map(linha -> Integer.parseInt(linha.substring(linha.indexOf(marcador) + marcador.length())))
                .toList();
    }

    private static void testarReservas() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(new EventosLider(pasta.resolve("reservas.txt")));
        registry.adicionar("A");
        registry.onHeartbeat("A", 0, Wire.MARGEM_BYTES + 100, 0);
        CountDownLatch inicio = new CountDownLatch(1);
        var tarefas = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var a = tarefas.submit(() -> { inicio.await(); return registry.reserveAndChoose("a", 80, 1, Set.of()); });
            var b = tarefas.submit(() -> { inicio.await(); return registry.reserveAndChoose("b", 80, 1, Set.of()); });
            inicio.countDown();
            exigir(a.get().size() + b.get().size() == 1, "reserva concorrente não excede espaço");
            registry.confirmarReserva("A", 80);
            exigir(registry.reserveAndChoose("c", 80, 1, Set.of()).isEmpty(), "ACK mantém espaço ocupado");
            exigir(registry.reserveAndChoose("d", 20, 1, Set.of()).equals(List.of("A")), "margem exata");
            registry.libertar("A", 20);
            exigir(registry.snapshot().get(0).reservados() == 0, "reserva libertada");
        } finally {
            tarefas.shutdownNow();
        }
    }

    private static void testarAutenticacao(ChunkDispatcher lider) throws Exception {
        String token = lider.gerarToken();
        KeyPair chave = chaves();
        try (Prova p = new Prova()) {
            p.iniciar("tutor", token, chave);
            p.enviar(p.prova("tutor", chaves()));
            p.enviarPing();
            p.esperarFecho();
            exigir(p.pongs.isEmpty(), "prova recusada não recebe Pong");
        }
        try (Prova p = new Prova()) {
            p.iniciar("tutor", token, chave);
            p.enviar(p.prova("outro-id", chave));
            p.esperarFecho();
        }
        try (Prova p = new Prova()) {
            p.autenticar("tutor", token, chave);
        }
        try (Prova p = new Prova()) {
            p.enviar("OLA;reuso;" + b64(chave.getPublic().getEncoded()) + ";" + token);
            p.esperarFecho();
        }
        String provaAntiga;
        try (Prova p = new Prova()) {
            p.iniciar("tutor", null, chave);
            provaAntiga = p.prova("tutor", chave);
            p.enviar(provaAntiga);
            p.confirmarProva();
            p.enviar("SUB;tpf-r-outra");
            p.esperarFecho();
        }
        try (Prova p = new Prova()) {
            p.iniciar("tutor", null, chave);
            p.enviar(provaAntiga);
            p.esperarFecho();
        }
        try (Prova p = new Prova()) {
            p.autenticar("tutor", null, chave);
            p.enviar("PUB;tpf-r-outra;HB;tutor;0;10");
            p.esperarFecho();
        }
        try (Prova p = new Prova()) {
            p.enviar("SUB;tpf-r-tutor");
            p.esperarFecho();
        }
        try (Prova p = new Prova()) {
            p.iniciar("expirada", lider.gerarToken(), chave);
            Thread.sleep(Wire.TOKEN_VALIDADE_MS);
            p.enviar(p.prova("expirada", chave));
            p.esperarFecho();
        }
        List<String> linhas = Files.readAllLines(pasta.resolve("replicas.txt"));
        exigir(linhas.equals(List.of("tutor;" + b64(chave.getPublic().getEncoded()))), "só a chave autorizada foi gravada");
        exigir(eventos().lines().filter(l -> l.contains(";ERRO;")).count() >= 7, "erros de autenticação registados");
        exigir(lider.removerReplica("tutor").get(5, TimeUnit.SECONDS), "limpeza do cenário de autenticação");
    }

    private static void testarArmazenamento(String chunk) throws Exception {
        byte[] cifra = Files.readAllBytes(pasta.resolve("selados").resolve(chunk + ".bin"));
        byte[] header = Files.readAllBytes(pasta.resolve("selados").resolve(chunk + ".hdr"));
        ReplicaStorage pequena = new ReplicaStorage(pasta.resolve("quota-curta"), cifra.length - 1);
        exigir(pequena.store(chunk, b64(header), b64(cifra)) == ReplicaStorage.Resultado.QUOTA
                && pequena.bytesUsed() == 0 && pequena.inventario().isEmpty(), "quota recusada antes da gravação");
        Path destino = pasta.resolve("store-repetido");
        ReplicaStorage repetida = new ReplicaStorage(destino, cifra.length);
        exigir(repetida.store(chunk, b64(header), b64(cifra)) == ReplicaStorage.Resultado.GUARDADO, "primeiro STORE");
        exigir(repetida.store(chunk, b64(header), b64(cifra)) == ReplicaStorage.Resultado.JA_EXISTIA
                && repetida.bytesUsed() == cifra.length, "STORE idempotente mesmo com quota cheia");
        Files.delete(destino.resolve(chunk + ".hdr"));
        var reaberta = new ReplicaStorage(destino, cifra.length);
        exigir(reaberta.inventario().isEmpty()
                && reaberta.store(chunk, b64(header), b64(cifra)) == ReplicaStorage.Resultado.GUARDADO
                && reaberta.inventario().equals(List.of(chunk)), "reenvio conclui gravação parcial após reinício");
    }

    private static void verificarFicheiros(String chunk, Set<String> replicas) throws Exception {
        for (String id : replicas) {
            Path pastaReplica = pasta.resolve("dados-" + id);
            byte[] cifra = Files.readAllBytes(pastaReplica.resolve(chunk + ".bin"));
            exigir(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(cifra)).equals(chunk),
                    "hash persistido em " + id);
            exigir(Files.isRegularFile(pastaReplica.resolve(chunk + ".hdr"))
                    && Files.notExists(pastaReplica.resolve("master.key"))
                    && Files.notExists(pastaReplica.resolve("catalogo.txt"))
                    && !new String(cifra, StandardCharsets.UTF_8).contains("Texto de ensaio"),
                    "só cifra e cabeçalho em " + id);
        }
    }

    private static void medirPlacement() {
        var candidatos = List.of(new Placement.Candidate("8MB", 8_000_000), new Placement.Candidate("2MB", 2_000_000),
                new Placement.Candidate("4MB", 4_000_000), new Placement.Candidate("6MB", 6_000_000));
        var inversos = List.of(candidatos.get(3), candidatos.get(2), candidatos.get(1), candidatos.get(0));
        Map<String, Integer> contagens = new HashMap<>();
        int total = 10_000;
        for (int i = 0; i < total; i++) {
            String id = Integer.toHexString(i);
            String escolhida = Placement.choose(id, 4096, 1, candidatos, Set.of()).get(0);
            exigir(escolhida.equals(Placement.choose(id, 4096, 1, inversos, Set.of()).get(0)),
                    "ordem dos candidatos não altera a colocação");
            contagens.merge(escolhida, 1, Integer::sum);
        }
        double peso = candidatos.stream().mapToDouble(c -> Math.pow(c.livre(), Wire.ALFA)).sum();
        for (var c : candidatos) {
            double observado = contagens.getOrDefault(c.id(), 0) / (double) total;
            double esperado = Math.pow(c.livre(), Wire.ALFA) / peso;
            exigir(Math.abs(observado - esperado) < 0.02, "distribuição ponderada de " + c.id());
            System.out.printf(java.util.Locale.ROOT, "alfa=%.0f %s %.2f%%%n", Wire.ALFA, c.id(), observado * 100);
        }
    }

    private static String selar(SeladorChunks selador, Path dados, long ate) throws Exception {
        exigir(selador.selarPendentesAgora() == 1, "um novo chunk");
        try (var ficheiros = Files.newDirectoryStream(dados.resolve("selados"), "*.hdr")) {
            for (Path hdr : ficheiros) {
                if (Files.readString(hdr).lines().anyMatch(linha -> linha.equals("lsnAte=" + ate)))
                    return hdr.getFileName().toString().substring(0, 64);
            }
        }
        throw new AssertionError("Cabeçalho não encontrado para LSN " + ate);
    }

    private static void esperarCopias(String chunk, Set<String> replicas) throws Exception {
        esperar(() -> new Catalog(pasta.resolve("catalogo.txt")).copias(chunk).equals(replicas),
                "cópias " + replicas + " para " + chunk);
    }

    private static Catalog.EntradaCatalogo entrada(String chunk) throws Exception {
        return new Catalog(pasta.resolve("catalogo.txt")).snapshot().stream()
                .filter(e -> e.chunkId().equals(chunk)).findFirst().orElseThrow();
    }

    private static String eventos() throws Exception { return Files.readString(pasta.resolve("eventos-lider.txt")); }
    private static boolean viva(ChunkDispatcher lider, String id) { return lider.estado().contains(id + " · VIVA"); }
    private static String b64(byte[] dados) { return Base64.getEncoder().encodeToString(dados); }
    private static KeyPair chaves() throws Exception { return KeyPairGenerator.getInstance("Ed25519").generateKeyPair(); }

    @FunctionalInterface interface Condicao { boolean verificada() throws Exception; }
    private static void esperar(Condicao condicao, String detalhe) throws Exception {
        long limite = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condicao.verificada()) {
            if (System.nanoTime() >= limite) throw new AssertionError(detalhe);
            Thread.sleep(25);
        }
    }

    private static void exigir(boolean condicao, String mensagem) {
        if (!condicao) throw new AssertionError(mensagem);
    }

    private static final class Replica implements AutoCloseable {
        private final Thread thread;
        private final AtomicReference<Exception> erro = new AtomicReference<>();

        Replica(String id, ChunkDispatcher lider, long quota) {
            this(id, lider, quota, lider.gerarToken());
        }

        Replica(String id, ChunkDispatcher lider, long quota, String token) {
            ReplicaService replica = new ReplicaService(id, url, quota, token, pasta);
            thread = new Thread(() -> {
                try { replica.run(); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                catch (Exception e) { erro.set(e); }
            }, "replica-check-" + id);
            thread.setDaemon(true);
            thread.start();
        }

        @Override public void close() throws InterruptedException {
            thread.interrupt();
            thread.join(3_000);
            exigir(!thread.isAlive() && erro.get() == null, thread.getName() + ": " + erro.get());
        }
    }

    private static final class Prova implements WebSocket.Listener, AutoCloseable {
        private static final HttpClient CLIENTE = HttpClient.newHttpClient();
        private final LinkedBlockingQueue<String> mensagens = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<ByteBuffer> pongs = new LinkedBlockingQueue<>();
        private final CountDownLatch fechada = new CountDownLatch(1);
        private final StringBuilder texto = new StringBuilder();
        private final WebSocket ws;
        private String nonce;

        Prova() throws Exception {
            ws = CLIENTE.newWebSocketBuilder().buildAsync(URI.create(url), this).get(5, TimeUnit.SECONDS);
        }

        void iniciar(String id, String token, KeyPair chave) throws Exception {
            enviar("OLA;" + id + (token == null ? "" : ";" + b64(chave.getPublic().getEncoded()) + ";" + token));
            String desafio = ler();
            exigir(desafio.startsWith("DESAFIO;"), "desafio recebido");
            nonce = desafio.substring("DESAFIO;".length());
        }

        String prova(String id, KeyPair chave) throws Exception {
            var assinatura = Signature.getInstance("Ed25519");
            assinatura.initSign(chave.getPrivate());
            assinatura.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
            return "PROVA;" + id + ";" + b64(assinatura.sign());
        }

        void autenticar(String id, String token, KeyPair chave) throws Exception {
            iniciar(id, token, chave);
            enviar(prova(id, chave));
            confirmarProva();
        }

        void confirmarProva() throws Exception {
            byte[] desafio = Base64.getDecoder().decode(nonce);
            enviarPing().get(5, TimeUnit.SECONDS);
            exigir(ByteBuffer.wrap(desafio).equals(pongs.poll(5, TimeUnit.SECONDS)), "Pong após a prova");
            exigir(mensagens.isEmpty(), "hub não envia mensagem de aplicação após a prova");
        }

        CompletableFuture<WebSocket> enviarPing() {
            return ws.sendPing(ByteBuffer.wrap(Base64.getDecoder().decode(nonce)));
        }

        void enviar(String mensagem) throws Exception {
            ws.sendText(mensagem, true).get(5, TimeUnit.SECONDS);
        }

        String ler() throws InterruptedException {
            String mensagem = mensagens.poll(5, TimeUnit.SECONDS);
            if (mensagem == null) throw new AssertionError("Sem resposta do hub");
            return mensagem;
        }

        void esperarFecho() throws InterruptedException {
            exigir(fechada.await(5, TimeUnit.SECONDS), "hub desliga a ligação inválida");
        }

        @Override public CompletionStage<?> onText(WebSocket ws, CharSequence dados, boolean ultimo) {
            texto.append(dados);
            if (ultimo) {
                mensagens.add(texto.toString());
                texto.setLength(0);
            }
            ws.request(1);
            return null;
        }

        @Override public CompletionStage<?> onPong(WebSocket ws, ByteBuffer dados) {
            byte[] bytes = new byte[dados.remaining()];
            dados.get(bytes);
            pongs.add(ByteBuffer.wrap(bytes));
            ws.request(1);
            return null;
        }

        @Override public CompletionStage<?> onClose(WebSocket ws, int codigo, String motivo) {
            fechada.countDown();
            return null;
        }

        @Override public void onError(WebSocket ws, Throwable erro) { fechada.countDown(); }
        @Override public void close() { ws.abort(); }
    }
}
