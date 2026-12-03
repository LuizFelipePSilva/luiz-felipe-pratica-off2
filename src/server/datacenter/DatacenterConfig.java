package server.datacenter;

public final class DatacenterConfig {
  public static final String HOST = System.getenv().getOrDefault("DATACENTER_HOST", "127.0.0.1");
  public static final int COMPUTE_TCP_BASE = 3500;
  public static final int COMPUTE_HTTP_BASE = 3600;
  public static final int COMPUTE_REGISTRY_BASE = 4500;
  public static final int COMPUTE_OBJECT_BASE = 4550;
  public static final int STORAGE_REGISTRY_BASE = 4600;
  public static final int STORAGE_OBJECT_BASE = 4700;

  private DatacenterConfig() {
  }

  public static String computeHost(int id) {
    return System.getenv().getOrDefault("COMPUTE_HOST_" + id, HOST);
  }

  public static String storageHost(int id) {
    return System.getenv().getOrDefault("STORAGE_HOST_" + id, HOST);
  }

  public static int computeTcpPort(int id) {
    return COMPUTE_TCP_BASE + id;
  }

  public static int computeHttpPort(int id) {
    return COMPUTE_HTTP_BASE + id;
  }

  public static int computeRegistryPort(int id) {
    return COMPUTE_REGISTRY_BASE + id;
  }

  public static int computeObjectPort(int id) {
    return COMPUTE_OBJECT_BASE + id;
  }

  public static int storageRegistryPort(int id) {
    return STORAGE_REGISTRY_BASE + id;
  }

  public static int storageObjectPort(int id) {
    return STORAGE_OBJECT_BASE + id;
  }
}
