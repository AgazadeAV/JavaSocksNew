import javax.net.ssl.SSLSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class StructClient {
  int id;
  int level; // -1 - stopped
  LinkedList<ByteBuffer> listData = new LinkedList<>();
  Lock mutex = new ReentrantLock(true);
  Socket socket;
}
