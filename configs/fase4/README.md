# Configuracoes da fase 4

Tres brokers em linha: broker1 (10.0.3.20) - broker2 (10.0.4.20) - broker3 (10.0.5.20).
Cada broker so tem os vizinhos imediatos em `peer`. Os testes estao no `demo/teste.sh` (f4-0, f4-1, f4-2).

| No   | Broker  | Publica / subscreve                                              | Esperado |
|------|---------|------------------------------------------------------------------|----------|
| pub1 | broker1 | north/station7/temperature qos=1 (200), north/station7/humidity qos=2 (100) | - |
| pub2 | broker1 | south/station2/humidity qos=1 (100), north/station8/temperature qos=1 (100) | - |
| pub3 | broker3 | south/station1/temperature qos=1 (100)                            | - |
| sub1 | broker1 | south/station1/temperature qos=1                                  | 100 (do pub3, dois saltos) |
| sub2 | broker2 | north/station7/humidity qos=2                                     | 100 em G2 (um salto) |
| sub3 | broker3 | north/station7/* qos=2                                            | 300 (dois saltos) |
| sub4 | broker3 | at 10 s subscribe north/station8/temperature, at 20 s unsubscribe | so as publicadas nesse intervalo |

Na captura no broker2 (tools/ligacoes.py): south/station2/humidity nao aparece em nenhuma ligacao
entre brokers, e north/station8/temperature so aparece entre os ~10 s e os ~20 s do sub4.
