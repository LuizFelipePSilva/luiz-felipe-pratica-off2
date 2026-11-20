package communication;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

/** Transporte UDP para os sensores enviarem leituras às Bordas. */
public class UDP implements MessageTransporter {
    private final DatagramSocket socket;
    private final int maxMessageSize;

    public UDP() throws IOException { this(0, 65507); }

    public UDP(int port) throws IOException { this(port, 65507); }

    public UDP(int port, int maxMessageSize) throws IOException {
        if (maxMessageSize <= 0 || maxMessageSize > 65507) {
            throw new IllegalArgumentException("Tamanho UDP inválido");
        }
        this.socket = new DatagramSocket(port);
        this.maxMessageSize = maxMessageSize;
    }

    /** Construtor mantido para compatibilidade com a estrutura inicial. */
    public UDP(String ip, int id, int porta) throws IOException {
        this(porta);
    }

    @Override
    public void send(String host, int port, byte[] message) throws IOException {
        if (message.length > maxMessageSize) {
            throw new IOException("Mensagem UDP excede o limite configurado");
        }
        DatagramPacket packet = new DatagramPacket(
                message, message.length, InetAddress.getByName(host), port);
        socket.send(packet);
    }

    public void send(String host, int port, String message) throws IOException {
        send(host, port, message.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public byte[] receive() throws IOException {
        DatagramPacket packet = new DatagramPacket(new byte[maxMessageSize], maxMessageSize);
        socket.receive(packet);
        byte[] result = new byte[packet.getLength()];
        System.arraycopy(packet.getData(), packet.getOffset(), result, 0, packet.getLength());
        return result;
    }

    public byte[] receive(int timeoutMillis) throws IOException {
        socket.setSoTimeout(timeoutMillis);
        try {
            return receive();
        } catch (SocketTimeoutException exception) {
            return null;
        }
    }

    public int getLocalPort() {
        return socket.getLocalPort();
    }

    @Override
    public void close() {
        socket.close();
    }
}
