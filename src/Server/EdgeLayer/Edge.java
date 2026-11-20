package Server.EdgeLayer;

import communication.UDP;

import java.io.IOException;

public class Edge {
    public static void main(String[] args) throws IOException {
        try(UDP edge = new UDP(6000)){
            byte[] data = edge.receive();
            System.out.println(new String(data));
        }
        catch(IOException e) {
            System.out.println(e.getMessage());
        }
    }
}
