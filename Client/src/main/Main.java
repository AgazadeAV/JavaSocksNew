public class Main {
  public static void main(String[] args) {
    try {
      int i = 0;
      while (i < 5) {
        SocketClient.run("192.168.242.120", 443);
        try {
          Thread.sleep(5000);
        } catch (InterruptedException ignored) {
        }
        i++;
      }
    } catch (Exception ignored) {
    }
    System.exit(0);
  }
}
