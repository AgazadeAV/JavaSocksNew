import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Calendar;
import java.util.LinkedList;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.*;

import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSocket;

public class ServerProxy {
  public static SSLSocket proxySocket;
  public static LinkedList<ByteBuffer> listData = new LinkedList<>();
  public static Lock mutex = new ReentrantLock();
  public static boolean isProxyRun;
  public static boolean isLogined;


  public static void run(SSLServerSocketFactory sslServerSocketFactory, int port) {
    try (SSLServerSocket sslServerSocket = (SSLServerSocket) sslServerSocketFactory.createServerSocket(port)) {
      System.out.println(now() + "[+] start proxy server, port: " + port);
      while (true) {
        proxySocket = (SSLSocket) sslServerSocket.accept();
        proxySocket.setSoTimeout(10000);
        System.out.println(now() + "[+] proxy connected on port: " + port);
        mutex.lock();
        listData.clear();
        mutex.unlock();
        // need reset clients

        try {
          startProxy();
        } catch (Exception e) {
        }
        proxySocket.close();
        proxySocket = null;
        Thread.sleep(100);
      }
    } catch (Exception e) {
    }
  }

  private static void startProxy() throws InterruptedException {
    isLogined = false;
    Thread proxyFrom = new Thread(() -> ThreadProxyFrom());
    Thread proxyTo = new Thread(() -> ThreadProxyTo());
    proxyFrom.start();
    proxyTo.start();
    proxyFrom.join();
    proxyTo.join();
    System.out.println(now() + "[-] proxy disconnected");
  }

  public static void ThreadProxyFrom() {
    isProxyRun = true;
    byte[] firstMessage = {(byte) 'T', (byte) 'E', (byte) 'S', (byte) 'T'};
    boolean isGetFirstMessage = false;

    try {
      InputStream input = proxySocket.getInputStream();
      byte[] buffer = new byte[4];
      while (isProxyRun) {
        int bytesRead = 0;
        try {
          bytesRead = input.read(buffer);
        } catch (SocketTimeoutException e) {
          continue;
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
        if (bytesRead <= 0) {
          break;
        } else if (bytesRead < 4) {
          if (!isGetFirstMessage) {
            isProxyRun = false;
            break;
          }
        } else if (bytesRead == 4) {
          if (!isGetFirstMessage) {
            isGetFirstMessage = true;
            if (Arrays.equals(firstMessage, buffer)) {
              isLogined = true;
              continue;
            } else {
              isProxyRun = false;
              break;
            }
          } else {
            if (!isLogined) {
              isProxyRun = false;
              break;
            }
          }

          int id_client = readShortInt(buffer, 0);
          if (id_client == 0) {

            id_client = readShortInt(buffer, 2);
            ServerClients.mutex.lock();
            StructClient pc = ServerClients.mapClients.get(id_client);
            ServerClients.mutex.unlock();

            if (pc != null) {
              pc.level = -1;
              ServerClients.mutex.lock();
              ServerClients.mapClients.remove(id_client);
              ServerClients.mutex.unlock();
            }
            continue;
          }

          ServerClients.mutex.lock();
          StructClient pc = ServerClients.mapClients.get(id_client);
          ServerClients.mutex.unlock();

          int data_len = readShortInt(buffer, 2);
          if (data_len < 0) {
          } else if (data_len == 0) {
            // TODO: close client and remove from clients
          } else {
            ByteBuffer buf = ByteBuffer.allocate(data_len);
            int tries = 10;
            while (tries > 0) {
              try {
                bytesRead = input.read(buf.array(), buf.position(), data_len - buf.position());
              } catch (SocketTimeoutException e) {
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
              if (bytesRead < 0) {
                break;
              }
              buf.position(buf.position() + bytesRead);
              if (buf.position() >= data_len) {
                break;
              }
              tries--;
            }
            if (bytesRead < 0) {
              break;
            }
            if (buf.position() != data_len) {
              break;
            }

            if (pc != null) {
              pc.mutex.lock();
              pc.listData.add(buf);
              int n2 = pc.listData.size();
              pc.mutex.unlock();

            } else {
              SendCloseClient(id_client);
            }
          }
        }
      }
    } catch (Exception e) {
    } finally {
      isProxyRun = false;
    }
  }

  public static void ThreadProxyTo() {
    isProxyRun = true;
    boolean sendFirstMessage = false;
    byte[] firstMessage = {(byte) 0x03, (byte) 0x04, (byte) 0x0A, (byte) 0x0D};
    try {
      OutputStream output = proxySocket.getOutputStream();
      while (isProxyRun) {
        ByteBuffer buf = null;
        int n = 0;
        if (!isLogined) {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
          }
          continue;
        }
        if (!sendFirstMessage) {
          buf = ByteBuffer.wrap(firstMessage);
          buf.compact();
          sendFirstMessage = true;
        } else {
          mutex.lock();
          if (!listData.isEmpty()) {
            buf = listData.removeFirst();
          }
          mutex.unlock();
        }
        if (buf != null) {
          n = buf.position();
          if (n > 0) {
            byte[] buffer1 = new byte[n];
            mutex.lock();
            buf.flip();
            buf.get(buffer1);
            mutex.unlock();

            try {
              output.write(buffer1, 0, n);
              output.flush();
            } catch (SocketTimeoutException e) {
            } catch (IOException e) {
              throw new RuntimeException(e);
            }

          }
        }
      }
    } catch (Exception e) {
    } finally {
      isProxyRun = false;
    }
  }

  public static void SendCloseClient(int id) {
    ByteBuffer wbuf = ByteBuffer.allocate(4);
    wbuf.putShort((short) id);
    wbuf.putShort((short) 0);
    mutex.lock();
    listData.add(wbuf);
    mutex.unlock();
  }

  public static int readShortInt(byte[] data, int offset) {
    if (data.length < offset + 2) {
      throw new IllegalArgumentException("Not enough bytes to read a short");
    }
    return (((data[offset] & 0xFF) << 8) | (data[offset + 1] & 0xFF));
  }

  public static final String DATE_FORMAT_NOW = "yyyy-MM-dd HH:mm:ss";

  public static String now() {
    Calendar cal = Calendar.getInstance();
    SimpleDateFormat sdf = new SimpleDateFormat(DATE_FORMAT_NOW);
    return sdf.format(cal.getTime()) + " ";
  }

}
