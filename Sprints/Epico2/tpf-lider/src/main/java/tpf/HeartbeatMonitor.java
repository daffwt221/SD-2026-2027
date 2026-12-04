package tpf;

final class HeartbeatMonitor {
    private ReplicaRegistry.Estado estado = ReplicaRegistry.Estado.MORTA;
    private long ultimoHeartbeat;

    void receber(long agora) {
        ultimoHeartbeat = agora;
        estado = ReplicaRegistry.Estado.VIVA;
    }

    void atualizar(long agora) {
        if (estado == ReplicaRegistry.Estado.MORTA) return;
        long idade = agora - ultimoHeartbeat;
        if (idade >= Wire.MORTA_MS) estado = ReplicaRegistry.Estado.MORTA;
        else if (idade >= Wire.SUSPEITA_MS) estado = ReplicaRegistry.Estado.SUSPEITA;
    }

    ReplicaRegistry.Estado estado() { return estado; }

    long ultimoHeartbeat() { return ultimoHeartbeat; }
}
