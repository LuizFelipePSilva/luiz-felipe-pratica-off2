package Devices;

import communication.UDP;

import java.io.IOException;

public class Device {
    public static void main(String[] args) {
        try (UDP device = new UDP(6001)) {
            device.send("localhost", 6000, "{\"sensor\":\"Norte-01\",\"rain\":2}");

        } catch (IOException ex) {
            throw new RuntimeException(ex);
        }
    }
}
