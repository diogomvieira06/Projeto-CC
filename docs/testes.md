# Testes — Fases 1 e 2

Cada teste indica o objetivo, a configuração, a carga, as condições de rede, os comandos,
o resultado esperado e o resultado obtido. As configurações estão em `configs/` e os
resultados verificam-se com `tools/check_logs.py`, que compara o registo do publicador
(a referência) com o do subscritor.

## Preparação comum (CORE)

1. Abrir a topologia (4 routers em anel, 5 LAN), iniciar a sessão e esperar ~30 s pelo OSPF.
2. Confirmar a conectividade, no `pub1`: `ping -c 3 10.0.3.20`.
3. Abrir terminais nos nós `broker1`, `sub1` e `pub1`; no `sub1` e no `pub1`: `mkdir -p /tmp/tp2`.
4. Nos terminais dos nós (utilizador `root`), usar sempre caminhos completos (`/home/core/...`).

Comandos para arrancar os três papéis (trocar `<fase>` por `fase1-teste` ou `fase2`):

```bash
# broker1
/home/core/Projeto-CC/run.sh broker --id broker1 --config /home/core/Projeto-CC/configs/<fase>/broker1.conf
# sub1
/home/core/Projeto-CC/run.sh subscriber --id sub1 --config /home/core/Projeto-CC/configs/<fase>/sub1.conf
# pub1
/home/core/Projeto-CC/run.sh publisher --id pub1 --config /home/core/Projeto-CC/configs/<fase>/pub1.conf
```

Verificação, no fim (num dos nós):

```bash
cd /home/core/Projeto-CC
python3 tools/check_logs.py --pub /tmp/tp2/pub1.log configs/<fase>/pub1.conf \
                            --sub /tmp/tp2/sub1.log configs/<fase>/sub1.conf
```

Percursos na topologia: `pub1 → sw1 → r1 → L1 → r2 → sw3 → broker1` e
`broker1 → sw3 → r2 → L1 → r1 → sw2 → sub1`. Os dois saltos atravessam a **L1**, por isso
é nessa ligação que se configuram as perdas.

---

## T0 — Testes automáticos (unitários)

**Objetivo:** verificar os formatos binários, a delimitação TCP, a configuração e os registos,
sem rede.

```bash
python3 -m unittest discover -s tests -v
```

| Ficheiro | Testes | O que verifica |
|---|---|---|
| `tests/test_protocols.py` | 24 | Bytes exatos de cada cabeçalho (SubControl, PUBLISH, ACK); mensagens TCP recebidas um byte de cada vez e várias num só `recv`; datagramas truncados em qualquer ponto; volta do `seq`; distinção PUBLISH/ACK pelo tipo; envio real por sockets TCP e UDP |
| `tests/test_config.py` | 9 | Ficheiros da fase 1 e da figura 4 do enunciado; ordem das chaves repetidas; 19 ficheiros errados que têm de ser rejeitados |
| `tests/test_delivery_log.py` | 3 | Formato `<timestamp_ms> <id> <topico> <message_id>`, relógio Unix em ms e flush por linha |

**Resultado obtido:** 36 testes, todos OK.

---

## F1 — Primeira publicação (fase 1)

| | |
|---|---|
| **Objetivo** | Uma publicação vai do publicador ao broker e chega ao subscritor; sessão TCP antes do primeiro datagrama UDP |
| **Configuração** | `configs/fase1-teste/` |
| **Carga** | 1 fluxo, 20 publicações a 5/s, `qos=1` |
| **Rede** | Sem perdas |
| **Ordem** | broker1 → sub1 → pub1 |
| **Captura** | No `broker1`, antes do broker: `tcpdump -i eth0 -w /home/core/captura-fase1.pcap port 7310 or port 7311 &` (parar com `kill %1`) |

**Esperado:** os dois registos com as mesmas 20 publicações; `RESULTADO: OK`.

**Obtido (CORE, 11/11):**

```text
pub1.log: 20 publicacoes
sub1.log: 20 linhas, em falta 0, repetidas 0 em G1 (aceitavel) e 0 em G2, nao pedidas 0, desconhecidas 0
RESULTADO: OK
```

Na captura (`captures/captura-fase1.pcap`):

| Pacotes | Conteúdo | Tamanho dos dados |
|---|---|---|
| 1–3 | Handshake TCP sub1 ↔ broker1 (porta 7310) | — |
| 4 | `HELLO` do sub1 (4 de cabeçalho + papel, porta, tamanho + `"sub1"`) | 12 |
| 6 | `WELCOME` (sessão + porta UDP 7311) | 10 |
| 8 | `SUBSCRIBE` (`qos`, tamanho + `"north/station7/temperature"`) | 32 |
| 9 | `SUBACK` | 5 |
| 11–17 | O mesmo para o pub1 (`HELLO` e `WELCOME`) | 12, 10 |
| 18 | Primeiro `PUBLISH` pub1 → broker1, ~2 s depois do `WELCOME` (`start_after`) | 53 |
| 19 | Cópia broker1 → sub1, com o mesmo `message_id` | 53 |

---

## F2-1 — Publicador arranca antes do broker

| | |
|---|---|
| **Objetivo** | Os clientes repetem a ligação enquanto o broker não está à escuta (o banco de testes arranca os papéis em simultâneo) |
| **Configuração** | `configs/fase2/` |
| **Rede** | Sem perdas |
| **Ordem** | pub1 → (3 s) → sub1 → broker1 |

**Esperado:** nenhum erro de ligação; `RESULTADO: OK` com 200 publicações.

**Obtido (local, 127.0.0.1, 15/11):** publicador e subscritor arrancados 1,5 s antes do broker;
20 de 20 publicações entregues, `RESULTADO: OK`.
**CORE:** por fazer.

---

## F2-2 — Perdas na rede (G1)

| | |
|---|---|
| **Objetivo** | G1 recupera as perdas: todas as publicações chegam; as repetições são aceitáveis |
| **Configuração** | `configs/fase2/` |
| **Carga** | 1 fluxo, 200 publicações a 10/s, `qos=1`; `drain = 10` |
| **Rede** | **Loss = 20% na ligação L1** (duplo clique na ligação r1–r2 no CORE); afeta PUBLISH e ACK nos dois saltos |
| **Ordem** | broker1 → sub1 → pub1 |
| **Captura** | No `broker1`: `tcpdump -i eth0 -w /home/core/captura-fase2.pcap port 7310 or port 7311 &` |

**Esperado:** `em falta 0`; publicações repetidas em G1; `RESULTADO: OK`.

**Obtido (CORE, 15/11):**

```text
pub1.log: 200 publicacoes
sub1.log: 320 linhas, em falta 0, repetidas 74 em G1 (aceitavel) e 0 em G2, nao pedidas 0, desconhecidas 0
RESULTADO: OK
```

Captura: 1182 pacotes, 0 perdidos pelo `tcpdump`. Cada publicação gera, sem perdas, 4 datagramas
no broker: `PUBLISH` pub1 → broker1 (53 B), `ACK` broker1 → pub1 (10 B),
cópia broker1 → sub1 (53 B), `ACK` sub1 → broker1 (10 B).

Para listar as retransmissões (datagramas `PUBLISH` exatamente iguais enviados mais de uma vez):

```bash
tshark -r captures/captura-fase2.pcap -Y "udp.length == 61" -T fields \
       -e ip.src -e ip.dst -e udp.payload | sort | uniq -c | awk '$1 > 1'
```

**Origem das repetições:** (1) perde-se o `ACK` do sub1, o broker retransmite e o sub1 regista
outra vez; (2) perde-se o `ACK` do broker ao pub1, o pub1 retransmite e o broker volta a
entregar a publicação. Ambas são permitidas em G1. A segunda poderia ser evitada se o broker
reconhecesse retransmissões do publicador pelo `seq` (melhoria prevista).

No fim, repor **Loss = 0** na L1.

---

## F2-3 — Subscritor parado abaixo de `evict_after`

| | |
|---|---|
| **Objetivo** | Pausa abaixo de `evict_after` (5 s): o subscritor recupera as entregas quando é retomado |
| **Configuração** | `configs/fase2/` |
| **Rede** | Sem perdas |
| **Ordem** | broker1 → sub1 → pub1; logo depois de arrancar o pub1, num **segundo terminal do sub1**: |

```bash
PG=$(ps -o pgid= -p $(pgrep -f "main.py subscriber") | tr -d ' '); kill -STOP -- -$PG; echo pausado; sleep 3; kill -CONT -- -$PG; echo retomado
```

**Esperado:** `em falta 0`; `RESULTADO: OK` (podem surgir repetições de retransmissões feitas
durante a pausa).

**Obtido (local, 127.0.0.1, 15/11, `evict_after = 3`, pausa de 1,5 s, 100 publicações):**
100 de 100 entregues, 5 repetidas em G1, `RESULTADO: OK`.
**CORE:** por fazer.

---

## F2-4 — Subscritor parado acima de `evict_after` (expulsão)

| | |
|---|---|
| **Objetivo** | Pausa acima de `evict_after`: o broker fecha a sessão TCP e descarta a fila; o subscritor não entrega publicações posteriores |
| **Configuração** | `configs/fase2/` |
| **Rede** | Sem perdas |
| **Ordem** | Como em F2-3, mas com `sleep 10` |

**Esperado:** o sub1 termina pouco depois de ser retomado; o seu registo tem bastante menos de 200
linhas, terminando em publicações de pouco antes da pausa. O `check_logs.py` indica publicações
em falta (`FALHOU`), o que, neste teste, é o resultado correto.

```bash
tail -3 /tmp/tp2/sub1.log
wc -l /tmp/tp2/pub1.log /tmp/tp2/sub1.log
```

**Obtido (local, 127.0.0.1, 15/11, `evict_after = 3`, pausa de 6 s, 100 publicações):**
o sub1 registou as publicações 1 a 20 (anteriores à pausa) e nenhuma depois.
Tempo até à expulsão, medido pelo fecho do socket no broker: **3,05 s** depois do `SIGSTOP`
(critério: nem antes nem muito depois de `evict_after`).
**CORE:** por fazer.
