package ai.pipestream.enrich;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.BindException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import org.junit.jupiter.api.Test;

class DeadEndpointTest {

  @Test
  void refusesConnections_andNoServerCanTakeItsPort() throws Exception {
    try (DeadEndpoint dead = new DeadEndpoint()) {
      int port = URI.create(dead.url()).getPort();
      assertThat(port).isPositive();
      assertThatThrownBy(() -> new Socket("127.0.0.1", port).close())
          .isInstanceOf(ConnectException.class);
      assertThatThrownBy(
          () -> new ServerSocket(port, 1, InetAddress.getByName("127.0.0.1")).close())
          .isInstanceOf(BindException.class);
    }
  }
}
