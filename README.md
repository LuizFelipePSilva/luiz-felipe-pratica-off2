# Prática de Sistemas Distribuídos

Requer apenas JDK 21; não há dependências de bibliotecas externas.

## Compilar

```bash
mkdir -p out
javac --release 21 -d out $(find src -name '*.java')
```

## Executar o sistema

```bash
java -cp out Main
```

O `Main` inicia os serviços independentes, exibe os logs de inicialização e coleta uma janela de medições. Enquanto o menu/resultado do Dashboard está em foco, os logs dos serviços são acumulados sem aparecer por cima da interface; após cada consulta, são exibidos antes de o menu ser redesenhado. Assim, os logs não se perdem e o Dashboard permanece legível. Cada opção dispara uma consulta HTTP ao cluster; a opção `0` encerra a simulação e os processos.

```text
========================================
 DASHBOARD
========================================
 1. Consultar pressão e todas as análises
 2. Consultar pressão atmosférica
 3. Consultar risco de alagamento (chuva)
 4. Consultar saúde dos sensores
 5. Consultar nowcasting
 6. Consultar movimento de frente
 7. Consultar extremos
 0. Encerrar a simulação
```

Se a entrada padrão estiver fechada (por exemplo, em execução não interativa), o `Main` executa as consultas padrão `FLOOD_RISK` e `ATMOSPHERIC_PRESSURE` antes de encerrar.

## HTTP e RMI

O Dashboard conversa com o Datacenter apenas por HTTP. Cada réplica Compute expõe um gateway HTTP nas portas `3601` a `3603` e converte a consulta em chamadas RMI ao líder e ao Storage.

```text
Dashboard --HTTP--> Compute (gateway) --RMI--> Storage
Dashboard <--HTTP-- Compute (gateway) <--RMI-- Storage
```

Endpoints disponíveis em qualquer Compute:

```bash
curl http://127.0.0.1:3601/api/status
curl http://127.0.0.1:3601/api/analyses/FLOOD_RISK
curl http://127.0.0.1:3601/api/analyses/ATMOSPHERIC_PRESSURE
curl "http://127.0.0.1:3601/api/history?zone=ALL"
```

O gateway resolve o líder automaticamente: se a réplica consultada não for líder, ela encaminha a operação por RMI e devolve a resposta em JSON. O caminho Borda → Compute continua em TCP.

## Executar um cenário

Rode cada caso separadamente para ver os logs dos serviços no terminal:

```bash
java -cp out tests.CT01
java -cp out tests.CT02
java -cp out tests.CT03
java -cp out tests.CT04
java -cp out tests.CT05
```
