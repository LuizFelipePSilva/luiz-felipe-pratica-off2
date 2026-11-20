package communication;

import java.io.IOException;

public interface MessageTransporter extends AutoCloseable {
    void send(String host, int port, byte[] message) throws IOException;
    byte[] receive() throws IOException;
    void close() throws IOException;
}
