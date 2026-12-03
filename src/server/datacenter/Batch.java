package server.datacenter;

import java.io.Serializable;

public record Batch(String id, String zone, long windowStart, long windowEnd,
    double rain, double wind, double pressure, double temperature,
    double humidity, int sensorCount, int anomalyCount, String sensorIds)
    implements Serializable {
  private static final long serialVersionUID = 1L;

  public String toWire() {
    return String.join("|", id, zone, Long.toString(windowStart), Long.toString(windowEnd),
        Double.toString(rain), Double.toString(wind), Double.toString(pressure),
        Double.toString(temperature), Double.toString(humidity), Integer.toString(sensorCount),
        Integer.toString(anomalyCount), sensorIds);
  }

  public static Batch fromWire(String value) {
    String[] fields = value.split("\\|", -1);
    if (fields.length != 12)
      throw new IllegalArgumentException("Lote inválido");
    return new Batch(fields[0], fields[1], Long.parseLong(fields[2]), Long.parseLong(fields[3]),
        Double.parseDouble(fields[4]), Double.parseDouble(fields[5]), Double.parseDouble(fields[6]),
        Double.parseDouble(fields[7]), Double.parseDouble(fields[8]), Integer.parseInt(fields[9]),
        Integer.parseInt(fields[10]), fields[11]);
  }
}
