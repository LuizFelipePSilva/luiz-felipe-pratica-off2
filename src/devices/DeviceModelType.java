package devices;

public enum DeviceModelType {
  PRECIPITACAO("rain", "mm/h", Sentido.ACIMA, 5, 10, 50),
  RAJADA_VENTO("gust", "km/h", Sentido.ACIMA, 30, 50, 75),
  PRESSAO("pressure", "hPa", Sentido.ABAIXO, 1010, 1000, 995),
  TEMPERATURA("temp", "°C", Sentido.ACIMA, 35, 40, 45),
  UMIDADE("humidity", "%", Sentido.ABAIXO, 30, 20, 12),
  DESCARGA_ELETRICA("lightning", "raios/min", Sentido.ACIMA, 1, 5, 15),
  NIVEL_DRENAGEM("level", "cm", Sentido.ACIMA, 150, 250, 350);

  public enum Severidade {
    NORMAL, ATENCAO, ALERTA, CRITICO
  }

  private enum Sentido {
    ACIMA, ABAIXO
  }

  private final String chaveJson;
  private final String unidade;
  private final Sentido sentido;
  private final double atencao;
  private final double alerta;
  private final double critico;

  DeviceModelType(String chaveJson, String unidade, Sentido sentido,
      double atencao, double alerta, double critico) {
    this.chaveJson = chaveJson;
    this.unidade = unidade;
    this.sentido = sentido;
    this.atencao = atencao;
    this.alerta = alerta;
    this.critico = critico;
  }

  public String getChaveJson() {
    return chaveJson;
  }

  public String getUnidade() {
    return unidade;
  }

  public Severidade classificar(double valor) {
    if (excede(valor, critico))
      return Severidade.CRITICO;
    if (excede(valor, alerta))
      return Severidade.ALERTA;
    if (excede(valor, atencao))
      return Severidade.ATENCAO;
    return Severidade.NORMAL;
  }

  private boolean excede(double valor, double limite) {
    return sentido == Sentido.ACIMA ? valor > limite : valor < limite;
  }

  public static DeviceModelType fromChaveJson(String chave) {
    for (DeviceModelType t : values()) {
      if (t.chaveJson.equals(chave))
        return t;
    }
    throw new IllegalArgumentException("Tipo desconhecido: " + chave);
  }
}
