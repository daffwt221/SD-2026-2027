package tpf;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class ReplicaRegistry {
    public enum Estado { VIVA, SUSPEITA, MORTA }

    public record Situacao(String id, Estado estado, long quota, long usados, long reservados,
                           long ultimoHeartbeat) { }

    private static final class Replica {
        final HeartbeatMonitor heartbeat = new HeartbeatMonitor();
        long quota;
        long usados;
        long reservados;

        long livre() {
            long disponivel = quota - usados;
            return disponivel < Long.MIN_VALUE + reservados ? Long.MIN_VALUE : disponivel - reservados;
        }
    }

    private final Map<String, Replica> replicas = new HashMap<>();
    private final EventosLider eventos;

    public ReplicaRegistry(EventosLider eventos) {
        this.eventos = eventos;
    }

    public synchronized void adicionar(String id) {
        replicas.computeIfAbsent(id, ignorado -> new Replica());
    }

    public synchronized void remover(String id) {
        replicas.remove(id);
    }

    public synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        if (usados < 0 || quota < 0) throw new IllegalArgumentException("Ocupação ou quota inválida");
        Replica replica = replicas.get(id);
        if (replica == null) return;
        Estado anterior = replica.heartbeat.estado();
        replica.usados = usados;
        replica.quota = quota;
        replica.heartbeat.receber(agora);
        transicao(id, anterior, replica.heartbeat.estado());
    }

    public synchronized void atualizarEstados(long agora) {
        replicas.forEach((id, replica) -> {
            Estado anterior = replica.heartbeat.estado();
            replica.heartbeat.atualizar(agora);
            transicao(id, anterior, replica.heartbeat.estado());
        });
    }

    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        List<Placement.Candidate> candidatos = replicas.entrySet().stream()
                .filter(e -> e.getValue().heartbeat.estado() != Estado.MORTA)
                .map(e -> new Placement.Candidate(e.getKey(), e.getValue().livre()))
                .toList();
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatos, exclude);
        for (String id : escolhidas) replicas.get(id).reservados += tamanho;
        return escolhidas;
    }

    public synchronized void confirmarReserva(String id, long tamanho) {
        Replica replica = replicas.get(id);
        if (replica == null || replica.reservados < tamanho) return;
        replica.reservados -= tamanho;
        replica.usados += Math.min(Long.MAX_VALUE - replica.usados, tamanho);
    }

    public synchronized void libertar(String id, long tamanho) {
        Replica replica = replicas.get(id);
        if (replica != null && replica.reservados >= tamanho) replica.reservados -= tamanho;
    }

    public synchronized List<Situacao> snapshot() {
        return replicas.entrySet().stream().map(e -> {
            Replica r = e.getValue();
            return new Situacao(e.getKey(), r.heartbeat.estado(), r.quota, r.usados,
                    r.reservados, r.heartbeat.ultimoHeartbeat());
        }).sorted(Comparator.comparing(Situacao::id)).toList();
    }

    private void transicao(String id, Estado anterior, Estado atual) {
        if (anterior != atual) eventos.registar("ESTADO", id + " " + anterior + " -> " + atual);
    }
}
