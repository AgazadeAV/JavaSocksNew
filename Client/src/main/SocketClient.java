import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

public class SocketClient {
  private static SSLSocket socket;
  private static final HashMap<Integer, StructClient> mapClients = new HashMap<>();
  private static LinkedList<ByteBuffer> listData = new LinkedList<>();
  private static int activeConnections;
  private static Lock mutex = new ReentrantLock();
  private static boolean isLogined;

    public static void run(String host, int port) {
        System.out.println("[" + now() + "] SocketClient: connecting to " + host + ":" + port);
        try {
            mapClients.clear();
            listData.clear();

            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, new TrustManager[]{new X509TrustManager() {
                public void checkClientTrusted(X509Certificate[] chain, String authType) {}
                public void checkServerTrusted(X509Certificate[] chain, String authType) {}
                public X509Certificate[] getAcceptedIssuers() { return null; }
            }}, new SecureRandom());
            SSLSocketFactory sslSocketFactory = sslContext.getSocketFactory();

            socket = (SSLSocket) sslSocketFactory.createSocket(host, port);
            socket.startHandshake();
            socket.setSoTimeout(10000);

            System.out.println("[" + now() + "] SocketClient: connected successfully to " + host + ":" + port);
            startSocket();
            System.out.println("[" + now() + "] SocketClient: socket session ended, disconnecting.");
        } catch (Exception e) {
            System.err.println("[" + now() + "] SocketClient: connection failed (" + e.getClass().getSimpleName() + "): " + e.getMessage());
            e.printStackTrace(System.err);
        } finally {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {}
                socket = null;
                System.out.println("[" + now() + "] SocketClient: socket closed.");
            }
        }
    }

  private static void startSocket() throws InterruptedException, SocketException {
    isLogined = false;
    socket.setSoTimeout(10000);
    Thread tfrom = new Thread(() -> {
      try {
        ThreadFrom();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });
    Thread tto = new Thread(() -> {
      try {
        ThreadTo();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    });
    tfrom.start();
    tto.start();
    tfrom.join();
    tto.join();
  }

  public static void ThreadFrom() throws IOException {
    byte[] firstMessage = {(byte) 0x03, (byte) 0x04, (byte) 0x0A, (byte) 0x0D};
    boolean isCheckFirstMessage = false;
    try {
      InputStream input = socket.getInputStream();
      byte[] buffer = new byte[4];
      while (socket != null) {
        mutex.lock();
        int ac = activeConnections;
        mutex.unlock();
        if (ac > 128) {
          Thread.sleep(ac);
        }
        int bytesRead = 0;
        try {
          bytesRead = input.read(buffer);
        } catch (SocketTimeoutException ignored) {
          continue;
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
        if (bytesRead < 0) {
          break;
        } else if (bytesRead < 4) {
          if (!isCheckFirstMessage) {
            break;
          }
        } else if (bytesRead == 4) {
          if (!isCheckFirstMessage) {
            isCheckFirstMessage = true;
            if (Arrays.equals(firstMessage, buffer)) {
              isLogined = true;
              continue;
            } else {
              break;
            }
          } else {
            if (!isLogined) {
              break;
            }
          }
          int id_client = readShortInt(buffer, 0);
          StructClient pc = null;
          if (id_client != 0) {
            mutex.lock();
            pc = mapClients.get(id_client);
            mutex.unlock();
            if (pc == null) {
              pc = new StructClient();
              pc.id = id_client;
            }
          }
          int data_len = readShortInt(buffer, 2);
          if (data_len < 0) {
          } else if (data_len == 0) {
            if (id_client == 0) {
              mutex.lock();
              for (Integer id : mapClients.keySet()) {
                pc = mapClients.get(id);
                if (pc != null) {
                  pc.level = -1;
                  pc.sended = -1;
                }
              }
              mapClients.clear();
              mutex.unlock();
            } else {
              pc.level = -1;
              pc.sended = -1;
              mutex.lock();
              mapClients.remove(pc.id);
              mutex.unlock();
            }
          } else {
            if (pc == null) {
              continue;
            }
            ByteBuffer buf = ByteBuffer.allocate(data_len);
            int tries = 20;
            while (tries > 0) {
              try {
                bytesRead = input.read(buf.array(), buf.position(), (data_len - buf.position()));
              } catch (SocketTimeoutException ignored) {
                continue;
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
              if (bytesRead < 0) {
                break;
              }
              buf.position(buf.position() + bytesRead);
              if (buf.position() < data_len) {
                Thread.sleep(10);
              } else {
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
            if (pc.level == 0) {
              Thread t = thread_level0(pc, buf);
              t.start();
            } else {
              pc.mutex.lock();
              pc.listData.add(buf);
              pc.mutex.unlock();
            }
          }
        }// else {
//          try {
//            Thread.sleep(100);
//          } catch (InterruptedException e) {
//          }
//        }
      }
    } catch (Exception e) {
    }
    if (socket != null) {
      socket.close();
      socket = null;
    }
  }

  private static Thread thread_level0(StructClient pc, ByteBuffer buf) {
    return new Thread(() -> {
      try {
        int r = read_level0_message(pc, buf);
        if (r == 0) {
          mutex.lock();
          mapClients.put(pc.id, pc);
          mutex.unlock();
        }
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
  }

  public static void ThreadTo() throws IOException {
    boolean isSendFirstMessage = false;
    try {
      OutputStream output = socket.getOutputStream();
      while ((socket != null) && (socket.isConnected())) {
        ByteBuffer buf = null;
        int n = 0;
        if (!isSendFirstMessage) {
          isSendFirstMessage = true;
          buf = ByteBuffer.wrap("TEST".getBytes());
          buf.compact();
        } else {
          if (!isLogined) {
            try {
              Thread.sleep(100);
            } catch (InterruptedException e) {
            }
            continue;
          }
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
            } catch (SocketTimeoutException ignored) {
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          }
        } else {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
          }
        }
      }
    } catch (Exception e) {
    }
    if (socket != null) {
      socket.close();
      socket = null;
    }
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

  private static int read_level0_message(StructClient pc, ByteBuffer buf) {
    int reply = 0;
    try {
      buf.flip();
      int cmd = buf.get();
      if (cmd != 1) {
        return -1;
      }
      int addressType = buf.get();

      byte[] defaultAddress = {0, 0, 0, 0};
      InetAddress inetAddress = InetAddress.getByAddress(defaultAddress);
      switch (addressType) {
        case 0x01: // IPv4
          byte[] ipv4 = new byte[4];
          buf.get(ipv4, 0, ipv4.length);
          inetAddress = InetAddress.getByAddress(ipv4);
          break;
        case 0x03: // Domain name
          int domainLength = buf.get();
          byte[] domainBytes = new byte[domainLength];
          buf.get(domainBytes, 0, domainBytes.length);
          String host = new String(domainBytes, StandardCharsets.UTF_8);
          try {
            inetAddress = InetAddress.getByName(host);
          } catch (UnknownHostException e) {
            reply = 4; // HOST_UNREACHABLE
          }
          break;
        case 0x04: // IPv6
          byte[] ipv6 = new byte[16];
          buf.get(ipv6, 0, ipv6.length);
          inetAddress = InetAddress.getByAddress(ipv6);
          break;
        default:
          return -2;
      }
      byte[] portBytes = new byte[2];
      buf.get(portBytes, 0, portBytes.length);
      int targetPort = ((portBytes[0] & 0xFF) << 8) | (portBytes[1] & 0xFF);
      buf.compact();

      if (reply == 0) {
        reply = doConnect(inetAddress, targetPort, pc);
      }
      byte[] b = ReplyCommandMessageBytes(reply, inetAddress, targetPort);

      ByteBuffer wbuf = ByteBuffer.allocate(b.length + 4);
      wbuf.putShort((short) pc.id);
      wbuf.putShort((short) b.length);
      wbuf.put(b, 0, b.length);

      // add (send) to server
      mutex.lock();
      listData.add(wbuf);
      mutex.unlock();

      if (reply == 0) {
        if (pc.socket != null) {
          pc.level++;
          pc.socket.setSoTimeout(10000);
          new Thread(() -> clientThread(pc)).start();
        }
      }
      return reply;

    } catch (Exception e) {
    }
    return -3;
  }

  private static int doConnect(InetAddress cmdInetAddress, int cmdPort, StructClient pc) throws IOException {
    int reply = 0; // ServerReply.SUCCEEDED;
    try {
      pc.socket = new Socket(cmdInetAddress, cmdPort);
      pc.socket.setSoTimeout(3000);
      return reply;
    } catch (Exception e) {
      if (e.getMessage().equals("Connection refused")) {
        reply = 5; // ServerReply.CONNECTION_REFUSED;
      } else if (e.getMessage().equals("Operation timed out")) {
        reply = 6; // ServerReply.TTL_EXPIRED;
      } else if (e.getMessage().equals("Network is unreachable")) {
        reply = 3; // ServerReply.NETWORK_UNREACHABLE;
      } else if (e.getMessage().equals("Connection timed out")) {
        reply = 6; // ServerReply.TTL_EXPIRED;
      } else {
        reply = 1; // ServerReply.GENERAL_SOCKS_SERVER_FAILURE;
      }
    }
    return reply;
  }

  private static byte[] ReplyCommandMessageBytes(int reply, InetAddress bindAddress, int bindPort) {
    byte[] bytes;
    int addressType;
    if (bindAddress.getAddress().length == 4) {
      addressType = 0x01;
      bytes = new byte[10];
      for (int i = 0; i < bindAddress.getAddress().length; i++) {
        bytes[i + 4] = bindAddress.getAddress()[i];
      }
      bytes[8] = getFisrtByteFromInt(bindPort);
      bytes[9] = getSecondByteFromInt(bindPort);
    } else {
      addressType = 0x04;
      bytes = new byte[22];
      for (int i = 0; i < bindAddress.getAddress().length; i++) {
        bytes[i + 4] = bindAddress.getAddress()[i];
      }
      bytes[20] = getFisrtByteFromInt(bindPort);
      bytes[21] = getSecondByteFromInt(bindPort);
    }
    bytes[0] = (byte) 5;
    bytes[1] = (byte) reply;
    bytes[2] = (byte) 0;
    bytes[3] = (byte) addressType;
    return bytes;
  }

  public static byte getFisrtByteFromInt(int num) {
    return (byte) ((num & 0xff00) >> 8);
  }

  public static byte getSecondByteFromInt(int num) {
    return (byte) (num & 0xff);
  }

  // thread
  public static void clientThread(StructClient pc) {
    mutex.lock();
    activeConnections++;
    mutex.unlock();

    Thread threadTo = new Thread(() -> clientTo(pc));

    threadTo.start();
    int iStop = 0;
    while ((pc.sended == 0) && (pc.level >= 0) && (iStop < 100)) {
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
      }
      iStop++;
    }
    if ((pc.level > 0) && (pc.sended > 0)) {
      Thread threadFrom = new Thread(() -> clientFrom(pc)); // clientDec(input, targetSocket) client(input,
      threadFrom.start();

      try {
        threadFrom.join();
        threadTo.join();
      } catch (Exception e) {
      }
    } else {
      try {
        threadTo.join();
      } catch (Exception e) {
      }
    }
    // pc.level = -1;
    try {
      pc.socket.close();
    } catch (IOException e) {
    }
    pc.socket = null;

    boolean isPresent;
    mutex.lock();
    isPresent = mapClients.containsKey(pc.id);
    if(isPresent) {
      mapClients.remove(pc.id);
    }
    mutex.unlock();
    if(isPresent) {
      if (pc.sended >= 0) {
        SendCloseClient(pc.id);
      }
    }

    mutex.lock();
    activeConnections--;
    mutex.unlock();
  }

  public static void clientFrom(StructClient pc) {
    try {
      InputStream input = pc.socket.getInputStream();
      byte[] buffer = new byte[65530];

      while (pc.sended >= 0) {
        int bytesRead = input.read(buffer);
        if (bytesRead <= 0) {
          pc.level = -1;
          break;
        } else {
          ByteBuffer wbuf = ByteBuffer.allocate(bytesRead + 4);
          wbuf.putShort((short) pc.id);
          wbuf.putShort((short) bytesRead);
          wbuf.put(buffer, 0, bytesRead);

          // add (send) to server
          mutex.lock();
          listData.add(wbuf);
          int n2 = listData.size();
          mutex.unlock();

          if (n2 > 1024) {
            int n3 = n2 / 1024;
            try {
              Thread.sleep(n3 * 1000);
            } catch (InterruptedException e) {
            }
          }
        }
      }
      // } catch (SocketTimeoutException ignored) {
    } catch (Exception e) {
      pc.level = -1;
    }
  }

  public static void clientTo(StructClient pc) {
    try {
      OutputStream output = pc.socket.getOutputStream();
      while (pc.sended >= 0) {
        if (pc.level < 0) {
          break;
        }
        ByteBuffer buf = null;
        pc.mutex.lock();
        if (!pc.listData.isEmpty()) {
          buf = pc.listData.removeFirst();
        }
        pc.mutex.unlock();

        if (buf != null) {
          int n = buf.position();
          if (n > 0) {
            byte[] buffer1 = new byte[buf.position()];
            buf.flip();
            buf.get(buffer1);
            output.write(buffer1, 0, n);
            output.flush();
            if (pc.sended == 0) {
              pc.sended++;
            }
          }
        } else {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
          }
        }
      }
    } catch (Exception e) {
      pc.level = -1;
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

}
