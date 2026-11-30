# Configuracoes da fase 3

Um broker (broker1), tres publicadores e quatro subscritores, para testar seletividade,
filtros sobrepostos, G1/G2 com perdas e a independencia entre subscritores.
Os passos de cada teste estao em docs/testes.md (F3-1, F3-2, F3-3).

| No   | Publica / subscreve                                              | Recebe (esperado)                                  |
|------|------------------------------------------------------------------|----------------------------------------------------|
| pub1 | north/station7/temperature qos=1 (200), north/station7/humidity qos=2 (100) | -                                         |
| pub2 | north/station8/temperature qos=2 (100)                           | -                                                  |
| pub3 | south/station1/temperature qos=1 (100), south/station2/humidity qos=1 (50) | -                                          |
| sub1 | north/station7/* qos=2                                           | 200 temperature st7 (G1) + 100 humidity st7 (G2) = 300 |
| sub2 | north/* qos=1 e north/station7/humidity qos=2 (sobrepostos)      | 200 st7 temp (G1) + 100 st7 hum (G2) + 100 st8 temp (G1) = 400 |
| sub3 | south/station1/temperature qos=1                                 | 100 (G1)                                           |
| sub4 | north/station8/temperature qos=2                                 | 100 (G2)                                           |

south/station2/humidity nao tem interessados: nao deve sair nenhum datagrama do broker com esse topico.
