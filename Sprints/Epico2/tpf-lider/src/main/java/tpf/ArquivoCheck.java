package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/** Analisa capturas offline de uma execução, sem alterar os ficheiros. */
public final class ArquivoCheck {
    private static final String USO = "Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]"
            + " [--referencia <pasta>] [--quotas <ficheiro>] [--r <n>]";
    private static final int CARACTERES_MINIMOS = 9;

    private record Opcoes(Path lider, List<Path> replicas, Path falhas, Path referencia, Path quotas, Integer r) {
        static Opcoes ler(String[] args) {
            var caminhos = new ArrayList<Path>();
            Path referencia = null, quotas = null;
            Integer r = null;
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if (!arg.startsWith("--")) {
                    caminhos.add(Path.of(arg));
                    continue;
                }
                if (++i == args.length) throw new IllegalArgumentException("Falta o valor de " + arg);
                switch (arg) {
                    case "--referencia" -> referencia = Path.of(args[i]);
                    case "--quotas" -> quotas = Path.of(args[i]);
                    case "--r" -> r = Integer.parseInt(args[i]);
                    default -> throw new IllegalArgumentException("Opção desconhecida " + arg);
                }
            }
            if (caminhos.size() < 2) throw new IllegalArgumentException("Indique as pastas de líder e réplica.");
            Path lider = caminhos.remove(0);
            Path ultimo = caminhos.get(caminhos.size() - 1);
            Path falhas = Files.isRegularFile(ultimo) ? caminhos.remove(caminhos.size() - 1) : null;
            if (caminhos.isEmpty() || !Files.isDirectory(lider)
                    || caminhos.stream().anyMatch(path -> !Files.isDirectory(path))
                    || (referencia != null && !Files.isDirectory(referencia))) {
                throw new IllegalArgumentException("Verifique os caminhos das pastas indicadas.");
            }
            if (r != null && r < 1) throw new IllegalArgumentException("R tem de ser positivo.");
            if (quotas == null && Files.isRegularFile(lider.resolve("quotas.txt"))) quotas = lider.resolve("quotas.txt");
            return new Opcoes(lider, caminhos, falhas, referencia, quotas, r);
        }
    }

    private record Intervalo(long de, long ate) {
        boolean contem(long lsn) { return de <= lsn && lsn <= ate; }
    }

    private record EntradaCatalogo(Intervalo intervalo, Set<String> replicas, boolean duravel) { }

    private record Evento(Instant instante, String tipo, String detalhe) {
        String[] campos() { return detalhe.split("[;\\s]+"); }
    }

    private record Replica(Path pasta, long usados, Set<String> chunks) { }

    private record Falha(String replica, Instant instante) { }

    private record Destino(String chunk, String replica) { }

    private ArquivoCheck() { }

    public static void main(String[] args) {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println(USO);
            return;
        }
        try {
            executar(Opcoes.ler(args));
        } catch (IOException | IllegalArgumentException | DateTimeException e) {
            System.err.println("ArquivoCheck: " + e.getMessage());
            System.err.println(USO);
            System.exit(2);
        }
    }

    private static void executar(Opcoes opcoes) throws IOException {
        var registos = registos(opcoes.lider().resolve("registos.log"));
        Path catalogo = opcoes.lider().resolve("catalogo.txt");
        var catalogoFinal = catalogo(catalogo);
        Path eventosLider = opcoes.lider().resolve("eventos-lider.txt");
        var eventosFinais = eventos(eventosLider);
        var eventosReferencia = opcoes.referencia() == null ? List.<Evento>of()
                : eventos(opcoes.referencia().resolve("eventos-lider.txt"));
        var historico = Stream.concat(eventosReferencia.stream(), eventosFinais.stream())
                .distinct().sorted(Comparator.comparing(Evento::instante)).toList();
        var replicas = replicas(opcoes.replicas());

        durabilidade(opcoes.referencia(), registos.keySet(), eventosReferencia);
        replicacao(catalogoFinal, replicas, Files.isRegularFile(catalogo), fator(opcoes.r(), eventosFinais));
        ocupacao(replicas, quotas(opcoes.quotas(), historico));
        reparacoes(opcoes.falhas(), historico);
        zeroKnowledge(registos.values(), replicas);
        integridade(historico, replicas.keySet(), Files.isRegularFile(eventosLider));
    }

    private static Map<Long, Registo> registos(Path caminho) throws IOException {
        var resultado = new TreeMap<Long, Registo>();
        for (String linha : Files.readAllLines(caminho)) {
            Registo registo = Registo.ler(linha);
            if (resultado.put(registo.lsn(), registo) != null)
                throw new IOException("LSN repetido em " + caminho + ": " + registo.lsn());
        }
        return resultado;
    }

    private static Map<String, EntradaCatalogo> catalogo(Path caminho) throws IOException {
        var resultado = new TreeMap<String, EntradaCatalogo>();
        if (Files.notExists(caminho)) return resultado;
        for (String linha : Files.readAllLines(caminho)) {
            String[] c = linha.split(";", -1);
            if (c.length != 6 || !Wire.idChunkValido(c[0]) || !Set.of("DURAVEL", "SELADO").contains(c[5]))
                throw new IOException("Entrada inválida em " + caminho + ": " + linha);
            Set<String> replicas = c[4].isEmpty() ? Set.of() : new TreeSet<>(List.of(c[4].split(",")));
            var intervalo = new Intervalo(Long.parseLong(c[1]), Long.parseLong(c[2]));
            var entrada = new EntradaCatalogo(intervalo, replicas, c[5].equals("DURAVEL"));
            if (resultado.put(c[0], entrada) != null)
                throw new IOException("Chunk repetido em " + caminho + ": " + c[0]);
        }
        return resultado;
    }

    private static List<Evento> eventos(Path caminho) throws IOException {
        if (Files.notExists(caminho)) return List.of();
        var resultado = new ArrayList<Evento>();
        for (String linha : Files.readAllLines(caminho)) {
            String[] c = linha.split(";", 3);
            if (c.length != 3) throw new IOException("Linha inválida em " + caminho + ": " + linha);
            resultado.add(new Evento(Instant.parse(c[0]), c[1], c[2]));
        }
        return resultado;
    }

    private static Map<String, Replica> replicas(List<Path> pastas) throws IOException {
        var resultado = new TreeMap<String, Replica>();
        for (Path pasta : pastas) {
            String nome = pasta.toAbsolutePath().normalize().getFileName().toString();
            String id = nome.startsWith("dados-") ? nome.substring("dados-".length()) : nome;
            if (!Wire.idReplicaValido(id) || resultado.containsKey(id))
                throw new IOException("Identificador de réplica inválido ou duplicado: " + pasta);
            long usados = 0;
            var chunks = new TreeSet<String>();
            try (var ficheiros = Files.newDirectoryStream(pasta, "*.bin")) {
                for (Path caminho : ficheiros) {
                    String base = caminho.getFileName().toString();
                    String chunk = base.substring(0, base.length() - ".bin".length());
                    if (!Wire.idChunkValido(chunk) || !Files.isRegularFile(caminho, NOFOLLOW_LINKS)) continue;
                    usados = Math.addExact(usados, Files.size(caminho));
                    if (Files.isRegularFile(pasta.resolve(chunk + ".hdr"), NOFOLLOW_LINKS)) chunks.add(chunk);
                }
            }
            resultado.put(id, new Replica(pasta, usados, chunks));
        }
        return resultado;
    }

    private static void durabilidade(Path referencia, Set<Long> finais, List<Evento> eventos) throws IOException {
        System.out.println("\n1. Durabilidade");
        if (referencia == null) {
            System.out.println("Referência indisponível. Use --referencia com a captura do líder anterior à falha.");
            return;
        }
        var emFalta = new TreeSet<>(registos(referencia.resolve("registos.log")).keySet());
        emFalta.removeAll(finais);
        Path catalogoReferencia = referencia.resolve("catalogo.txt");
        if (!Files.isRegularFile(catalogoReferencia) && !Files.isRegularFile(referencia.resolve("eventos-lider.txt"))) {
            System.out.println("LSN em falta: " + emFalta);
            System.out.println("Histórico de selagem e durabilidade indisponível na referência.");
            return;
        }

        var selados = new HashMap<String, Intervalo>();
        var duraveis = new HashSet<String>();
        catalogo(catalogoReferencia).forEach((id, entrada) -> {
            selados.put(id, entrada.intervalo());
            if (entrada.duravel()) duraveis.add(id);
        });
        for (Evento evento : eventos) {
            if (evento.tipo().equals("SELADO")) {
                String[] c = evento.detalhe().split(";");
                if (c.length >= 3 && c[0].startsWith("chunkId=")
                        && c[1].startsWith("lsnDe=") && c[2].startsWith("lsnAte=")) {
                    String id = c[0].substring("chunkId=".length());
                    long de = Long.parseLong(c[1].substring("lsnDe=".length()));
                    long ate = Long.parseLong(c[2].substring("lsnAte=".length()));
                    selados.put(id, new Intervalo(de, ate));
                }
            } else if (evento.tipo().equals("DURAVEL")) {
                duraveis.add(evento.detalhe());
            }
        }

        var nuncaSelados = new ArrayList<Long>();
        var seladosSemDuravel = new ArrayList<Long>();
        var duraveisPerdidos = new ArrayList<Long>();
        for (long lsn : emFalta) {
            var abrange = selados.entrySet().stream().filter(e -> e.getValue().contem(lsn)).toList();
            if (abrange.isEmpty()) nuncaSelados.add(lsn);
            else if (abrange.stream().anyMatch(e -> duraveis.contains(e.getKey()))) duraveisPerdidos.add(lsn);
            else seladosSemDuravel.add(lsn);
        }
        System.out.printf("Nunca selados (%d): %s%n", nuncaSelados.size(), nuncaSelados);
        System.out.printf("Selados sem DURAVEL (%d): %s%n", seladosSemDuravel.size(), seladosSemDuravel);
        System.out.printf("Duráveis perdidos (%d): %s%n", duraveisPerdidos.size(), duraveisPerdidos);
    }

    private static int fator(Integer explicito, List<Evento> eventos) {
        if (explicito != null) return explicito;
        int r = Wire.R;
        for (Evento evento : eventos)
            if (evento.tipo().equals("CONFIG_R")) r = Integer.parseInt(evento.detalhe());
        return r;
    }

    private static void replicacao(Map<String, EntradaCatalogo> catalogo, Map<String, Replica> replicas,
                                  boolean temCatalogo, int r) {
        System.out.println("\n2. Replicação final | R=" + r);
        if (!temCatalogo) System.out.println("Catálogo indisponível. Contagens limitadas às pastas fornecidas.");
        var pastasEmFalta = new TreeSet<String>();
        catalogo.values().forEach(entrada -> pastasEmFalta.addAll(entrada.replicas()));
        pastasEmFalta.removeAll(replicas.keySet());
        if (!pastasEmFalta.isEmpty())
            System.out.println("Contagens limitadas às pastas fornecidas. Réplicas sem pasta: " + pastasEmFalta);
        var ids = new TreeSet<>(catalogo.keySet());
        replicas.values().forEach(replica -> ids.addAll(replica.chunks()));
        int inferior = 0, igual = 0, superior = 0;
        for (String id : ids) {
            var disco = new TreeSet<String>();
            replicas.forEach((replicaId, replica) -> {
                if (replica.chunks().contains(id)) disco.add(replicaId);
            });
            var entrada = catalogo.get(id);
            if (!temCatalogo) {
                System.out.printf("%s disco=%s catálogo=N/D%n", id, disco);
            } else if (entrada == null) {
                System.out.printf("%s disco=%s catálogo=ausente%n", id, disco);
            } else {
                System.out.printf("%s disco=%s catálogo=%s%s%n", id, disco, entrada.replicas(),
                        disco.equals(entrada.replicas()) ? "" : " [DIVERGÊNCIA]");
            }
            if (disco.size() < r) inferior++;
            else if (disco.size() == r) igual++;
            else superior++;
        }
        System.out.printf("< R: %d | = R: %d | > R: %d%n", inferior, igual, superior);
    }

    private static Map<String, Long> quotas(Path ficheiro, List<Evento> historico) throws IOException {
        var quotas = new HashMap<String, Long>();
        for (Evento evento : historico)
            if (evento.tipo().equals("QUOTA")) lerQuota(quotas, evento.detalhe());
        if (ficheiro != null)
            for (String linha : Files.readAllLines(ficheiro)) lerQuota(quotas, linha);
        return quotas;
    }

    private static void lerQuota(Map<String, Long> quotas, String linha) throws IOException {
        String[] campos = linha.split(";", -1);
        if (campos.length != 2 || !Wire.idReplicaValido(campos[0]))
            throw new IOException("Quota inválida: " + linha);
        long bytes = Long.parseLong(campos[1]);
        if (bytes < 0) throw new IOException("Quota negativa: " + linha);
        quotas.put(campos[0], bytes);
    }

    private static void ocupacao(Map<String, Replica> replicas, Map<String, Long> quotas) {
        System.out.println("\n3. Ocupação");
        var percentagens = new ArrayList<Double>();
        replicas.forEach((id, replica) -> {
            long usados = replica.usados();
            Long quota = quotas.get(id);
            if (quota == null) {
                System.out.printf("%s: %d / N/D bytes (quota indisponível)%n", id, usados);
            } else if (quota == 0) {
                System.out.printf("%s: %d / 0 bytes (percentagem indefinida)%s%n", id, usados,
                        usados > 0 ? " [QUOTA EXCEDIDA]" : "");
            } else {
                double percentagem = 100.0 * usados / quota;
                percentagens.add(percentagem);
                System.out.printf(Locale.ROOT, "%s: %d / %d bytes (%.2f%%)%s%n", id, usados, quota, percentagem,
                        usados > quota ? " [QUOTA EXCEDIDA]" : "");
            }
        });
        if (percentagens.size() == replicas.size()) {
            double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElseThrow();
            double variancia = percentagens.stream().mapToDouble(p -> (p - media) * (p - media)).average().orElseThrow();
            System.out.printf(Locale.ROOT, "Desvio-padrão: %.2f pontos percentuais%n", Math.sqrt(variancia));
        } else {
            System.out.println("Desvio-padrão indisponível. São necessárias quotas positivas de todas as réplicas.");
        }
    }

    private static void reparacoes(Path ficheiro, List<Evento> historico) throws IOException {
        System.out.println("\n4. Reparações");
        if (ficheiro == null) {
            System.out.println("Instantes de falha indisponíveis. Forneça falhas.txt.");
            return;
        }
        var falhas = new ArrayList<Falha>();
        for (String linha : Files.readAllLines(ficheiro)) {
            String[] c = linha.split(";", -1);
            if (c.length != 2 || !Wire.idReplicaValido(c[0]))
                throw new IOException("Falha inválida em " + ficheiro + ": " + linha);
            falhas.add(new Falha(c[0], Instant.parse(c[1])));
        }
        falhas.sort(Comparator.comparing(Falha::instante));
        if (falhas.isEmpty()) System.out.println("Nenhuma falha registada no ficheiro.");
        for (int i = 0; i < falhas.size(); i++) {
            Falha falha = falhas.get(i);
            Instant limite = falhas.subList(i + 1, falhas.size()).stream().filter(f -> f.replica().equals(falha.replica()))
                    .map(Falha::instante).findFirst().orElse(Instant.MAX);
            reparacoesDaFalha(falha, limite, historico);
        }
    }

    private static void reparacoesDaFalha(Falha falha, Instant limite, List<Evento> historico) {
        var afetados = new HashSet<String>();
        var pendentes = new HashSet<Destino>();
        var reparados = new HashSet<String>();
        Instant morte = null, primeira = null, ultimoAck = null;
        boolean regressou = false;
        String replica = falha.replica();
        for (Evento evento : historico) {
            if (!evento.instante().isBefore(limite)) break;
            String[] c = evento.campos();
            if (morte == null) {
                if (evento.tipo().equals("ESTADO") && c.length == 4 && c[0].equals(replica)
                        && c[3].equals("MORTA") && !evento.instante().isBefore(falha.instante())) {
                    morte = evento.instante();
                } else if (c.length == 2 && c[1].equals(replica)) {
                    switch (evento.tipo()) {
                        case "ACK", "COPIA_CONFIRMADA" -> afetados.add(c[0]);
                        case "REMOVIDO", "COPIA_AUSENTE", "POSSE_FALHOU" -> afetados.remove(c[0]);
                        default -> { }
                    }
                }
            } else if ((evento.tipo().equals("REGRESSO") && c[0].equals(replica))
                    || (evento.tipo().equals("ESTADO") && c.length == 4 && c[0].equals(replica)
                            && c[1].equals("MORTA") && c[3].equals("VIVA"))) {
                regressou = true;
            } else if (!regressou && evento.tipo().equals("REPARACAO") && c.length == 3 && afetados.contains(c[0])) {
                pendentes.add(new Destino(c[0], c[2]));
                if (primeira == null) primeira = evento.instante();
            } else if (evento.tipo().equals("ACK") && c.length == 2 && pendentes.remove(new Destino(c[0], c[1]))) {
                reparados.add(c[0]);
                ultimoAck = evento.instante();
            }
        }

        System.out.printf("%s | falha: %s | MORTA: %s | Primeira REPARACAO: %s | Último ACK correspondente: %s"
                        + " | Chunks reparados: %s%n", replica, falha.instante(), instante(morte), instante(primeira),
                instante(ultimoAck), morte == null || afetados.isEmpty() ? "N/D" : Integer.toString(reparados.size()));
        if (morte == null) System.out.println("  Sem transição para MORTA no intervalo observado.");
        else if (afetados.isEmpty()) System.out.println("  Sem cópias confirmadas dessa réplica no histórico anterior.");
        if (morte != null)
            System.out.println("  Deteção após " + Duration.between(falha.instante(), morte).toMillis() + " ms.");
        if (ultimoAck != null)
            System.out.println("  Reparação em " + Duration.between(primeira, ultimoAck).toMillis() + " ms.");
    }

    private static String instante(Instant instante) {
        return instante == null ? "N/D" : instante.toString();
    }

    private static void zeroKnowledge(Iterable<Registo> registos, Map<String, Replica> replicas) throws IOException {
        System.out.println("\n5. Zero-knowledge");
        var trechos = new HashSet<String>();
        for (Registo registo : registos) janelas(registo.texto(), trecho -> {
            trechos.add(trecho);
            return false;
        });
        var ocorrencias = new ArrayList<String>();
        if (!trechos.isEmpty()) {
            for (var entrada : replicas.entrySet()) {
                Path pasta = entrada.getValue().pasta();
                try (var caminhos = Files.walk(pasta)) {
                    for (Path caminho : caminhos.filter(p -> Files.isRegularFile(p, NOFOLLOW_LINKS)).sorted().toList()) {
                        // Um byte inválido interrompe um trecho e não se confunde com um U+FFFD legítimo.
                        var conteudo = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPLACE)
                                .replaceWith("\uDFFF").decode(ByteBuffer.wrap(Files.readAllBytes(caminho)));
                        if (janelas(conteudo, trechos::contains))
                            ocorrencias.add(entrada.getKey() + "/" + pasta.relativize(caminho));
                    }
                }
            }
        }
        System.out.printf("Ocorrências de texto em claro: %d (ficheiros)%n", ocorrencias.size());
        ocorrencias.forEach(caminho -> System.out.println("  " + caminho));
    }

    private static boolean janelas(CharSequence texto, Predicate<String> corresponde) {
        int fim = 0;
        for (int i = 0; i < CARACTERES_MINIMOS; i++) {
            if (fim == texto.length()) return false;
            fim += Character.charCount(Character.codePointAt(texto, fim));
        }
        int inicio = 0;
        for (;;) {
            if (corresponde.test(texto.subSequence(inicio, fim).toString())) return true;
            if (fim == texto.length()) return false;
            inicio += Character.charCount(Character.codePointAt(texto, inicio));
            fim += Character.charCount(Character.codePointAt(texto, fim));
        }
    }

    private static void integridade(List<Evento> historico, Set<String> replicas, boolean temEventosFinais) {
        System.out.println("\n6. Integridade");
        if (!temEventosFinais) System.out.println("Histórico final indisponível.");
        var porReplica = new TreeMap<String, List<Evento>>();
        replicas.forEach(id -> porReplica.put(id, new ArrayList<>()));
        for (Evento evento : historico) {
            if (!evento.tipo().equals("INTEGRIDADE") && !evento.tipo().equals("POSSE_FALHOU")) continue;
            String[] c = evento.campos();
            if (c.length == 2) porReplica.computeIfAbsent(c[1], id -> new ArrayList<>()).add(evento);
        }
        porReplica.forEach((id, eventos) -> {
            long integridade = eventos.stream().filter(e -> e.tipo().equals("INTEGRIDADE")).count();
            System.out.printf("%s: INTEGRIDADE=%d POSSE_FALHOU=%d%n", id, integridade, eventos.size() - integridade);
            eventos.forEach(e -> System.out.printf("  %s %s %s%n", e.instante(), e.tipo(), e.campos()[0]));
        });
    }
}
