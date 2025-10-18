import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.LinkedList;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class StructClient {
  int id;
  int level;
  int sended;
  Socket socket;
  LinkedList<ByteBuffer> listData = new LinkedList<>();
  Lock mutex = new ReentrantLock();
}
