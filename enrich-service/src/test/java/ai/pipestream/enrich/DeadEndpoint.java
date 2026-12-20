package ai.pipestream.enrich;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;

/**
 * An endpoint that is not there: every connection to it is refused until it
 * is closed. It holds its port bound without listening. Taking a free port
 * and releasing it does not do that, since the next server in the test run
 * can be given the same port and answer.
 */
final class DeadEndpoint implements AutoCloseable {

  private final Socket held = new Socket();

  DeadEndpoint() throws IOException {
    held.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0));
  }

  String url() {
    return "http://127.0.0.1:" + held.getLocalPort();
  }

  @Override
  public void close() throws IOException {
    held.close();
  }
}
