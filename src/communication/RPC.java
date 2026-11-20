package communication;

import java.io.IOException;
import java.util.Objects;

/** RPC mínimo sobre TCP usando o formato textual METHOD\nPAYLOAD. */
public class RPC implements AutoCloseable {
    private final TCP connection;

    public RPC(String host, int port, int timeoutMillis) throws IOException {
        this.connection = TCP.connect(host, port, timeoutMillis);
    }

    public RPC(TCP connection) {
        this.connection = Objects.requireNonNull(connection, "connection");
    }

    public String call(String method, String payload) throws IOException {
        Objects.requireNonNull(method, "method");
        connection.send(method + "\n" + (payload == null ? "" : payload));
        return connection.receiveText();
    }

    @FunctionalInterface
    public interface Handler {
        String handle(String method, String payload) throws Exception;
    }

    /** Atende chamadas até o cliente fechar a conexão. */
    public static void serve(TCP connection, Handler handler) throws IOException {
        Objects.requireNonNull(handler, "handler");
        try (connection) {
            String request;
            while ((request = connection.receiveText()) != null) {
                int separator = request.indexOf('\n');
                String method = separator < 0 ? request : request.substring(0, separator);
                String payload = separator < 0 ? "" : request.substring(separator + 1);
                try {
                    connection.send("OK\n" + handler.handle(method, payload));
                } catch (Exception exception) {
                    connection.send("ERROR\n" + String.valueOf(exception.getMessage()));
                }
            }
        }
    }

    @Override
    public void close() throws IOException { connection.close(); }
}
