import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocketFactory;
import java.io.FileInputStream;
import java.security.KeyStore;
import java.security.SecureRandom;

public class Bridge {
  public Bridge(int socksport, int proxport) {
    try {
      SSLContext sslContext = SSLContext.getInstance("TLS");
      KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      KeyStore keyStore = KeyStore.getInstance("JKS");
      try (FileInputStream fis = new FileInputStream("keystore.jks")) {
        keyStore.load(fis, "password".toCharArray());
      }
      keyManagerFactory.init(keyStore, "password".toCharArray());
      sslContext.init(keyManagerFactory.getKeyManagers(), null, new SecureRandom());
      SSLServerSocketFactory sslServerSocketFactory = sslContext.getServerSocketFactory();

      Thread tProxy = new Thread(() -> ServerProxy.run(sslServerSocketFactory, proxport));
      Thread tClients = new Thread(() -> ServerClients.run(socksport));
      tProxy.start();
      tClients.start();

      tProxy.join();
      tClients.join();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
