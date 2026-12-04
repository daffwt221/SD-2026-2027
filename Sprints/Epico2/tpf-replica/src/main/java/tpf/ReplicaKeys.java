package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.EnumSet;
import java.util.List;

final class ReplicaKeys {
    private ReplicaKeys() { }

    static KeyPair carregarOuCriar(Path pasta) throws IOException, GeneralSecurityException {
        Path privada = pasta.resolve("chave.der");
        Path publica = pasta.resolve("chave-publica.der");
        boolean temPrivada = Files.exists(privada);
        boolean temPublica = Files.exists(publica);
        if (temPrivada != temPublica) throw new IOException("Par de chaves incompleto em " + pasta);
        if (temPrivada) {
            restringir(privada);
            restringir(publica);
            KeyFactory ed25519 = KeyFactory.getInstance("Ed25519");
            return new KeyPair(ed25519.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(publica))),
                    ed25519.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(privada))));
        }
        KeyPair chaves = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        gravar(publica, chaves.getPublic().getEncoded());
        try {
            gravar(privada, chaves.getPrivate().getEncoded());
        } catch (IOException e) {
            Files.deleteIfExists(publica);
            throw e;
        }
        return chaves;
    }

    private static void gravar(Path destino, byte[] bytes) throws IOException {
        Path tmp = Files.createTempFile(destino.getParent(), ".chave-", ".tmp");
        try {
            restringir(tmp);
            Files.write(tmp, bytes);
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    private static void restringir(Path ficheiro) throws IOException {
        if (Files.getFileAttributeView(ficheiro, PosixFileAttributeView.class) != null) {
            Files.setPosixFilePermissions(ficheiro, PosixFilePermissions.fromString("rw-------"));
            return;
        }
        AclFileAttributeView acl = Files.getFileAttributeView(ficheiro, AclFileAttributeView.class);
        if (acl == null) throw new IOException("Sistema de ficheiros sem permissões para proteger as chaves");
        var dono = AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(acl.getOwner())
                .setPermissions(EnumSet.allOf(AclEntryPermission.class)).build();
        acl.setAcl(List.of(dono));
    }
}
