import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.text.SimpleDateFormat;
import java.util.Calendar;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class ServerClients {
  public static boolean isrun;
  public static Map<Integer, StructClient> mapClients = new HashMap<>();
  public static Lock mutex = new ReentrantLock();
  public static String login;
  public static String password;

  // thread
  public static void run(int port) {
    try (ServerSocket serverSocket = new ServerSocket(port)) {
      int next_id = 1;
      isrun = true;
      System.out.println(now() + "[+] start clients server, port: " + port);
      int countClients = 0;
      while (isrun) {
        try {
          if (countClients > 10) {
            Thread.sleep(100); // *countClients
          }
          Socket clientSocket = serverSocket.accept();
          if ((ServerProxy.isProxyRun) && (ServerProxy.isLogined)) {
            StructClient pc = new StructClient();
            pc.mutex = new ReentrantLock(true);
            pc.socket = clientSocket;
            pc.socket.setSoTimeout(10000);

            mutex.lock();
            pc.id = next_id;
            if (next_id == 65535) {
              next_id = 1;
            } else {
              next_id++;
            }
            mapClients.put(pc.id, pc);
            countClients = mapClients.size();
            mutex.unlock();

            new Thread(() -> ThreadClient(pc)).start();

          } else {
            mutex.lock();
            if (!mapClients.isEmpty()) {
              mapClients.clear();
            }
            mutex.unlock();
          }
        } catch (IOException e) {
        }
      }
    } catch (Exception e) {
    }
  }

  public static void ThreadClient(StructClient pc) {
    Thread threadFrom = new Thread(() -> ThreadClientFrom(pc));
    Thread threadTo = new Thread(() -> ThreadClientTo(pc));
    threadFrom.start();
    threadTo.start();
    try {
      threadFrom.join();
      threadTo.join();
    } catch (InterruptedException e) {
    } finally {
      try {
        pc.socket.close();
      } catch (IOException e) {
      }
      mutex.lock();
      mapClients.remove(pc.id);
      int n2 = mapClients.size();
      mutex.unlock();
      if (n2 == 0) {
        ServerProxy.SendCloseClient(0);
      } else {
        ServerProxy.SendCloseClient(pc.id);
      }
    }
  }

  public static void ThreadClientFrom(StructClient pc) {
    try {
      int iStop = 0;
      InputStream input = pc.socket.getInputStream();
      byte[] buffer = new byte[65530];
      while ((ServerProxy.isProxyRun) && (ServerProxy.isLogined)) {
        int bytesRead = 0;
        try {
          bytesRead = input.read(buffer);
        } catch (SocketTimeoutException ignored) {
          continue;
        } catch (IOException e) {
          throw new RuntimeException(e);
        }

        if (bytesRead < 0) {
          pc.level = -1;
          break;
        } else if (bytesRead > 0) {
          if (pc.level == 0) {
            ByteBuffer readBuffer = ByteBuffer.allocate(bytesRead);
            readBuffer.put(buffer, 0, bytesRead);
            ByteBuffer outbuf = ByteBuffer.allocate(2);
            int r = read_level0(readBuffer, outbuf);
            if (r < 0) {
              pc.level = -1;
              break;
            } else if (r == 0) {
              pc.mutex.lock();
              pc.listData.add(outbuf);
              pc.level = -1;
              pc.mutex.unlock();
              break;
            } else {
              pc.mutex.lock();
              pc.listData.add(outbuf);
              pc.level++;
              pc.mutex.unlock();

              if (readBuffer.position() > 0) {
                ByteBuffer readBuffer2 = ByteBuffer.allocate(readBuffer.position());
                readBuffer.flip();
                readBuffer2.put(readBuffer);
                if (!read_level1(readBuffer2, pc)) {
                  break;
                }
              }
            }
          } else if ((pc.level == 1) || (pc.level == 2)) {
            ByteBuffer buf = ByteBuffer.allocate(bytesRead);
            buf.put(buffer, 0, bytesRead);
            if (!read_level1(buf, pc)) {
              break;
            }
          } else {
            ByteBuffer wbuf = ByteBuffer.allocate(bytesRead + 4);
            wbuf.putShort((short) pc.id);
            wbuf.putShort((short) bytesRead);
            wbuf.put(buffer, 0, bytesRead);
            ServerProxy.mutex.lock();
            ServerProxy.listData.add(wbuf);
            ServerProxy.mutex.unlock();
            iStop = 0;
          }
        } else {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
          }
          if (pc.level < 0) {
            iStop++;
            if (iStop > 50) {
              break;
            }
          }
        }
      }
    } catch (Exception e) {
    }
  }

  public static void ThreadClientTo(StructClient pc) {
    try {
      OutputStream output = pc.socket.getOutputStream();
      int iStop = 0;
      while ((ServerProxy.isProxyRun) && (ServerProxy.isLogined)) {
        ByteBuffer buf = null;
        pc.mutex.lock();
        if (!pc.listData.isEmpty()) {
          buf = pc.listData.removeFirst();
        }
        pc.mutex.unlock();

        if (buf != null) {
          int n = buf.position();
          if (n > 0) {
            byte[] buffer1 = new byte[n];
            buf.flip();
            buf.get(buffer1);

            try {
              output.write(buffer1, 0, n);
              output.flush();
              iStop = 0;
            } catch (SocketTimeoutException e) {
            } catch (IOException e) {
              throw new RuntimeException(e);
            }

          }
        } else {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
          }
          pc.mutex.lock();
          int level = pc.level;
          pc.mutex.unlock();
          if (level < 0) {
            iStop++;
            if (iStop > 50) {
              break;
            }
          }
        }
      }
    } catch (Exception e) {
      if (pc.level >= 0) {
        pc.level = -1 - pc.level;
      }
    }
  }

  private static int read_level0(ByteBuffer buf, ByteBuffer bufout) {
    try {
      byte[] handshake = new byte[2];
      buf.flip();
      buf.get(handshake, 0, handshake.length);
      int version = handshake[0];
      if (version != 5) {
        return -1;
      }
      byte needMethod = 0; // AuthType.NO_AUTH
      if ((login != null) && (password != null)) {
        needMethod = 2;
      }
      int nMethods = handshake[1];
      byte[] methods = new byte[nMethods];
      buf.get(methods, 0, nMethods);
      boolean f = false;
      for (int i = 0; i < nMethods; i++) {
        if (methods[i] == needMethod) {
          f = true;
          break;
        }
      }
      if (!f) {
        bufout.put(new byte[]{(byte) 0x05, (byte) 0xFF});
        return 0;
      }
      if (needMethod == 0) {
        // AuthType.NO_AUTH
        bufout.put(new byte[]{(byte) 0x05, (byte) 0x00}); // auth type NO_AUTH
        buf.compact();
        return 1;
      }
      // AuthType.USERNAME_PASSWORD
      bufout.put(new byte[]{(byte) 0x05, (byte) 0x02}); // auth type USERNAME_PASSWORD
      buf.compact();
      return 1;
    } catch (Exception e) {
    }
    return -1;
  }

  private static boolean read_level1(ByteBuffer buf, StructClient pc) {
    if ((login != null) && (password != null) && (pc.level == 1)) {
      ByteBuffer outbuf = ByteBuffer.allocate(2);
      int r = read_level1_auth(buf, outbuf);
      if (r < 0) {
        pc.level = -1;
        return false;
      } else if (r == 0) {
        pc.mutex.lock();
        pc.listData.add(outbuf);
        pc.level = -1;
        pc.mutex.unlock();
        return false;
      }
      pc.mutex.lock();
      pc.listData.add(outbuf);
      pc.level++;
      pc.mutex.unlock();
      if (buf.position() == 0) {
        return true;
      }
    }
    if (!read_level1_0(buf, pc)) {
      pc.level = -1;
      return false;
    }
    return true;
  }

  private static int read_level1_auth(ByteBuffer buf, ByteBuffer bufout) {
    try {
      buf.flip();
      byte upVersion = buf.get();
      if (upVersion != 1) {
        return -1;
      }
      int length = buf.get();
      byte[] busername = new byte[length];
      for (int i = 0; i < length; i++) {
        busername[i] = buf.get();
      }
      String username = new String(busername);
      length = buf.get();
      byte[] bpassword = new byte[length];
      for (int i = 0; i < length; i++) {
        bpassword[i] = buf.get();
      }
      String pass = new String(bpassword);
      if ((username.equals(login)) && (pass.equals(password))) {
        bufout.put(new byte[]{(byte) 0x01, (byte) 0x00}); // USER_PASS_OKAY
        buf.compact();
        return 1;
      }
      bufout.put(new byte[]{(byte) 0x01, (byte) 0x01}); // USER_PASS_NOT_OKAY
      buf.compact();
      return 0;
    } catch (Exception e) {
    }
    return -1;
  }

  private static boolean read_level1_0(ByteBuffer readBuffer, StructClient pc) {
    ByteBuffer wdata = ByteBuffer.allocate(512);
    int r = read_level1_1(readBuffer, pc, wdata);
    if (r > 0) {
      wdata.flip();
      pc.mutex.lock();
      pc.listData.add(wdata);
      pc.mutex.unlock();
      return false;
    } else if (r < 0) {
      return false;
    }
    int n = wdata.position();
    ByteBuffer buf = ByteBuffer.allocate(n + 4);
    buf.putShort((short) pc.id);
    buf.putShort((short) n);
    wdata.flip();
    buf.put(wdata);
    pc.level = 3;
    ServerProxy.mutex.lock();
    ServerProxy.listData.add(buf);
    ServerProxy.mutex.unlock();
    return true;
  }

  private static int read_level1_1(ByteBuffer readBuffer, StructClient pc, ByteBuffer wdata) {
    try {
      readBuffer.flip();
      int errReply = 0;
      byte cmdversion = readBuffer.get();
      if (cmdversion != 5) {
        return -1;
      }
      byte cmd = readBuffer.get();
      switch (cmd) {
        case 0x01:
          break;
        default:
          errReply = 7;
      }
      readBuffer.get(); // reserved
      byte addressType = readBuffer.get();
      if (!((addressType == 1) || (addressType == 3) || (addressType == 4))) {
        errReply = 1;
      }
      if (errReply == 0) {
        wdata.put((byte) cmd); // 1
        wdata.put((byte) addressType); // 2
      } else {
        wdata.put((byte) 5);
        wdata.put((byte) errReply);
        wdata.put((byte) 0);
        wdata.put((byte) addressType);
      }
      switch (addressType) {
        case 0x01:
          byte[] ipv4 = new byte[4];
          readBuffer.get(ipv4, 0, ipv4.length);
          wdata.put(ipv4, 0, ipv4.length);
          break;
        case 0x03:
          int domainLength = readBuffer.get();
          byte[] domainBytes = new byte[domainLength];
          readBuffer.get(domainBytes, 0, domainBytes.length);
          wdata.put((byte) domainLength);
          wdata.put(domainBytes, 0, domainBytes.length);
          break;
        case 0x04:
          byte[] ipv6 = new byte[16];
          readBuffer.get(ipv6, 0, ipv6.length);
          wdata.put(ipv6, 0, ipv6.length);
          break;
        default:
      }
      byte[] portBytes = new byte[2];
      readBuffer.get(portBytes, 0, portBytes.length);
      wdata.put(portBytes, 0, portBytes.length); // 4
      return errReply;
    } catch (Exception e) {
    }
    return -2;
  }

  public static final String DATE_FORMAT_NOW = "yyyy-MM-dd HH:mm:ss";

  public static String now() {
    Calendar cal = Calendar.getInstance();
    SimpleDateFormat sdf = new SimpleDateFormat(DATE_FORMAT_NOW);
    return sdf.format(cal.getTime()) + " ";
  }

}
