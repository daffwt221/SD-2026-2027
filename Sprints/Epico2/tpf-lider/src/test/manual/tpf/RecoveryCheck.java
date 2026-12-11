package tpf;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

public final class RecoveryCheck {
    public static void main(String[] args) throws Exception {
        boolean atraso = args.length > 0 && args[0].equals("atraso");
        System.setProperty("tpf.esperaManifesto", atraso ? "250" : "50");
        System.setProperty("tpf.ack.timeout.ms", "100");
        boolean posterior = args.length > 0 && args[0].equals("posterior");
        boolean lacuna = args.length > 0 && args[0].equals("lacuna");
        boolean falha5 = args.length > 0 && args[0].equals("falha5");
        System.setProperty("tpf.falha5", Boolean.toString(falha5));
        Path origem = Files.createTempDirectory("tpf-origem-");
        Path destino = Files.createTempDirectory("tpf-recuperacao-");
        byte[] chave = new byte[32];
        Files.write(origem.resolve("master.key"), chave);
        Files.write(destino.resolve("master.key"), chave);
        ChunkCrypto crypto = new ChunkCrypto(chave);
        Registo um = new Registo(1, Instant.EPOCH, "Ana", "arquivo", "primeiro");
        Registo dois = new Registo(2, Instant.EPOCH, "Bia", "arquivo", "segundo");
        Sealed primeiro = crypto.seal(Chunk.serializar(List.of(um)));
        Sealed segundo = crypto.seal(Chunk.serializar(List.of(dois)));

        Catalog original = new Catalog(origem.resolve("catalogo.txt"));
        Manifesto manifestoOriginal = new Manifesto(origem);
        if (lacuna) original.adicionar(primeiro.chunkId(), 1, 1, primeiro.ciphertext().length);
        else confirmar(original, primeiro, 1);
        String antigo = manifestoOriginal.criar(original.paraManifesto());
        if (!posterior) confirmar(original, segundo, 2);
        String recente = manifestoOriginal.criar(original.paraManifesto());

        EventosLider eventos = new EventosLider(destino.resolve("eventos-lider.txt"));
        Catalog catalogo = new Catalog(destino.resolve("catalogo.txt"));
        ReplicaRegistry registry = new ReplicaRegistry(eventos);
        for (String id : List.of("A", "B", "C")) {
            registry.adicionar(id);
            registry.onHeartbeat(id, 0, 100000, System.currentTimeMillis());
        }
        AtomicReference<Recovery> handler = new AtomicReference<>();
        AtomicReference<String> pedidoInicial = new AtomicReference<>();
        byte[] corrompido = primeiro.ciphertext();
        corrompido[0] ^= 1;
        Manifesto manifesto = new Manifesto(destino);
        Recovery recovery = new Recovery(destino, catalogo, registry, (topico, mensagem) -> {
            String[] p = mensagem.split(";");
            Recovery receptor = handler.get();
            if (mensagem.startsWith("MANIFESTO?;")) {
                if (atraso && pedidoInicial.compareAndSet(null, p[1])) return false;
                if (atraso) exigir(pedidoInicial.get().equals(p[1]), "A consulta repetida deve manter o pedido");
                receptor.onMessage("A", antigo + ";" + p[1]);
                receptor.onMessage("C", recente.replaceFirst("^MANIFESTO;2;", "MANIFESTO;99;") + ";" + p[1]);
                receptor.onMessage("B", recente + ";" + p[1]);
            } else if (mensagem.startsWith("INVENTARIO?;")) {
                for (String id : List.of("A", "B")) {
                    receptor.onMessage(id, "INVENTARIO;" + id + ";" + p[1] + ";2;"
                            + primeiro.chunkId() + "," + segundo.chunkId());
                }
            } else if (mensagem.startsWith("FETCH;")) {
                String id = topico.substring("tpf-r-".length());
                Sealed chunk = p[2].equals(primeiro.chunkId()) ? primeiro : segundo;
                receptor.onMessage(id, "DATA;" + id + ";" + p[1] + ";" + chunk.chunkId()
                        + ";" + chunk.keyVersion() + ";" + base64(chunk.salt()) + ";" + base64(chunk.nonce())
                        + ";" + base64(id.equals("A") && chunk == primeiro ? corrompido : chunk.ciphertext()));
            }
            return true;
        }, eventos, manifesto);
        handler.set(recovery);

        if (posterior) {
            exigir(recovery.recuperarTudo() == 2, "Duas cópias autenticadas devem salvar o chunk posterior ao manifesto");
            exigir(catalogo.copias(segundo.chunkId()).equals(Set.of("A", "B"))
                    && catalogo.obter(segundo.chunkId()).estado() == Catalog.Estado.DURAVEL,
                    "As duas réplicas verificadas devem constar no catálogo reconstruído");
            System.out.println("RecoveryCheck pós-manifesto OK");
            return;
        }
        if (falha5) {
            exigir(recovery.recuperarTudo() == 1 && manifesto.versao() == 1,
                    "A Falha 5 deve aceitar o primeiro manifesto autenticado e perder o segundo registo");
            exigir(Files.readString(destino.resolve("registos.log")).equals(um.serializar()),
                    "O manifesto antigo só deve ter o primeiro registo");
            System.out.println("RecoveryCheck Falha 5 OK");
            return;
        }
        if (lacuna) {
            exigir(recovery.recuperarTudo() == 2, "Uma lacuna não deve fazer perder LSN duráveis seguintes");
            Path log = destino.resolve("registos.log");
            exigir(Files.readString(log).equals(dois.serializar()), "O LSN recuperado deve ser preservado");
            RegistoLocal registos = new RegistoLocal(log);
            exigir(registos.acrescentar("C", "arquivo", "terceiro") == 3, "O LSN seguinte à lacuna deve ser 3");
            try (SeladorChunks selador = new SeladorChunks(log, destino.resolve("selados"),
                    destino.resolve("master.key"))) {
                exigir(selador.ultimoLsnSelado() == 2 && selador.selarPendentesAgora() == 1
                        && selador.ultimoLsnSelado() == 3, "O selador deve retomar a seguir à lacuna");
            }
            Files.writeString(log, new Registo(3, Instant.EPOCH, "C", "arquivo", "terceiro").serializar());
            try {
                new RegistoLocal(log);
                throw new AssertionError("Uma lacuna não declarada deve ser rejeitada");
            } catch (java.io.IOException expected) {
                // A recuperação declarou só a ausência do LSN 1.
            }
            System.out.println("RecoveryCheck lacuna OK");
            return;
        }

        exigir(recovery.recuperarTudo() == 2, "A recuperação deve escolher a versão autenticada mais alta");
        exigir(manifesto.versao() == 2, "A versão forjada deve ser ignorada");
        exigir(Files.readString(destino.resolve("registos.log")).equals(um.serializar() + dois.serializar()),
                "O log deve conter os dois registos por LSN");
        Catalog restaurado = new Catalog(destino.resolve("catalogo.txt"));
        exigir(restaurado.copias(primeiro.chunkId()).equals(Set.of("B")),
                "A recuperação deve retirar do catálogo a cópia com hash inválido");
        exigir(restaurado.obter(primeiro.chunkId()).estado() == Catalog.Estado.DURAVEL,
                "A perda de cópias não deve apagar a durabilidade já alcançada");
        String proximo = new Manifesto(destino).criar(restaurado.paraManifesto());
        exigir(proximo.startsWith("MANIFESTO;3;"), "A versão seguinte persiste após reinício");
        exigir(Files.readString(destino.resolve("eventos-lider.txt")).contains(";INTEGRIDADE;"
                + primeiro.chunkId() + ";A"), "A cópia corrompida deve gerar evento de integridade");

        try (SeladorChunks selador = new SeladorChunks(destino.resolve("registos.log"),
                destino.resolve("selados"), destino.resolve("master.key"))) {
            exigir(selador.ultimoLsnSelado() == 2, "O selador deve retomar sem selar os registos recuperados");
        }
        RegistoLocal registos = new RegistoLocal(destino.resolve("registos.log"));
        exigir(registos.acrescentar("C", "arquivo", "terceiro") == 3, "O LSN seguinte deve ser 3");

        Files.delete(destino.resolve("registos.log"));
        Files.delete(destino.resolve("selados").resolve(primeiro.chunkId() + ".bin"));
        catalogo.adicionarReplica(primeiro.chunkId(), "A");
        Recovery.Resultado parcial = recovery.recuperarComDiagnostico(1, 1);
        exigir(parcial.registos().equals(List.of(um)) && parcial.replicasUsadas().equals(Set.of("B"))
                        && parcial.emFalta().isEmpty() && parcial.falhasIntegridade().size() == 1,
                "A recuperação parcial deve contornar A e ler de B sem cópia local");
        exigir(recovery.recuperarComDiagnostico(2, 4).emFalta().equals(List.of(new Recovery.Intervalo(3, 4))),
                "A recuperação parcial deve indicar intervalos fora do catálogo");
        System.out.println("RecoveryCheck OK");
    }

    private static void confirmar(Catalog catalogo, Sealed chunk, long lsn) throws Exception {
        catalogo.adicionar(chunk.chunkId(), lsn, lsn, chunk.ciphertext().length);
        catalogo.confirmar(chunk.chunkId(), "A");
        catalogo.confirmar(chunk.chunkId(), "B");
    }

    private static String base64(byte[] dados) {
        return Base64.getEncoder().encodeToString(dados);
    }

    private static void exigir(boolean condicao, String mensagem) {
        if (!condicao) throw new AssertionError(mensagem);
    }
}
