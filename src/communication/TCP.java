package communication;

import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/** TCP com mensagens enquadradas por tamanho, evitando problemas de fragmentação. */
public class TCP implements Closeable {
    private static final int MAX_MESSAGE_SIZE = 16 * 1024 * 1024;
    private final Socket socket;
    private final DataInputStream input;
    private final DataOutputStream output;

    private TCP(Socket socket) throws IOException {
        this.socket = socket;
        this.input = new DataInputStream(socket.getInputStream());
        this.output = new DataOutputStream(socket.getOutputStream());
    }

    public static TCP connect(String host, int port, int timeoutMillis) throws IOException {
        Socket socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), timeoutMillis);
        return new TCP(socket);
    }

    public static TCP from(Socket socket) throws IOException {
        return new TCP(socket);
    }

    public synchronized void send(byte[] message) throws IOException {
        if (message.length > MAX_MESSAGE_SIZE) {
            throw new IOException("Mensagem TCP excede o limite permitido");
        }
        output.writeInt(message.length);
        output.write(message);
        output.flush();
    }

    public void send(String message) throws IOException {
        send(message.getBytes(StandardCharsets.UTF_8));
    }

    public byte[] receive() throws IOException {
        final int length;
        try {
            length = input.readInt();
        } catch (EOFException exception) {
            return null;
        }
        if (length < 0 || length > MAX_MESSAGE_SIZE) {
            throw new IOException("Tamanho de mensagem TCP inválido: " + length);
        }
        byte[] message = new byte[length];
        input.readFully(message);
        return message;
    }

    public String receiveText() throws IOException {
        byte[] message = receive();
        return message == null ? null : new String(message, StandardCharsets.UTF_8);
    }

    public Socket socket() { return socket; }

    @Override
    public void close() throws IOException { socket.close(); }

    public static class Server implements Closeable {
        private final ServerSocket serverSocket;

        public Server(int port) throws IOException {
            this.serverSocket = new ServerSocket(port);
        }

        public TCP accept() throws IOException {
            return TCP.from(serverSocket.accept());
        }

        public int getLocalPort() { return serverSocket.getLocalPort(); }

        @Override
        public void close() throws IOException { serverSocket.close(); }
    }
}
