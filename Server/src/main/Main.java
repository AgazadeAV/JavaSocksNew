import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.logging.*;
import java.util.logging.*;

// java -jar server_socks5.jar socksport=1162 proxport=8760 login=test pass=1234

public class Main {

  public static void main(String[] args) {
    for (String arg : args) {
      if (arg.equals("-h") || arg.equals("-help") || arg.equals("--h") || arg.equals("--help")) {
        System.out.println("use: socksport=1162 proxport=8760 login=test pass=1234");
        System.exit(0);
      }
    }
    Map<String, String> argsMap = new HashMap<>();
    for (String arg : args) {
      String[] parts = arg.split("=");
      argsMap.put(parts[0].trim(), parts[1].trim());
    }
    if (argsMap.containsKey("login")) {
      ServerClients.login = argsMap.get("login");
      System.out.println("login=" + ServerClients.login);
    }
    if (argsMap.containsKey("pass")) {
      ServerClients.password = argsMap.get("pass");
      System.out.println("pass=" + ServerClients.password);
    }
    int socksport = 1162;
    if (argsMap.containsKey("socksport")) {
      String p = argsMap.get("socksport");
      try {
        socksport = Integer.parseInt(p);
        if ((socksport < 0) || (socksport > 65535)) {
          System.err.println("socksport: invalid integer, need 0-65535");
          System.exit(1);
        }
      } catch (NumberFormatException e) {
        System.err.println("socksport: invalid integer format: " + p);
        System.exit(1);
      }
    }
    int proxport = 8760;
    if (argsMap.containsKey("proxport")) {
      String p = argsMap.get("proxport");
      try {
        proxport = Integer.parseInt(p);
        if ((proxport < 0) || (proxport > 65535)) {
          System.err.println("proxport: invalid integer, need 0-65535");
          System.exit(1);
        }
      } catch (NumberFormatException e) {
        System.err.println("proxport: invalid integer format: " + p);
        System.exit(1);
      }
    }
    new Bridge(socksport, proxport);
  }

}
