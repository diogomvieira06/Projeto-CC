# Testes — Fases 1 e 2

Para cada teste: objetivo, configuração, carga, condições de rede, **passo a passo com o terminal e o comando de cada passo**, resultado esperado e resultado obtido. As configurações estão em `configs/` e os resultados verificam-se com `tools/check_logs.py`, que compara o registo do publicador (a referência) com o do subscritor.

| Teste | O que prova | Resultado | Onde |
|---|---|---|---|
| T0 | Formatos binários, delimitação TCP, configuração e registos | 36 testes OK | VM, 17/11 |
| F1 | Uma publicação vai do publicador ao broker e chega ao subscritor | 20/20, OK | CORE, 11/11 e 17/11 |
| F2-1 | Os clientes esperam pelo broker; desistem ao fim do prazo | 200/200, OK | CORE, 17/11 |
| F2-2 | G1 recupera perdas de 20% na L1 | 200/200, 74 repetidas (G1), OK | CORE, 15/11 |
| F2-3 | Pausa abaixo de `evict_after`: o subscritor recupera tudo | Em falta 0, OK | CORE, 17/11 |
| F2-4 | Pausa acima de `evict_after`: o subscritor é expulso | Expulso 3,05 s após a pausa (`evict_after = 3`) | Local; CORE por fazer |

---

## Antes de começar

### Os terminais

| Terminal | Como se abre | Utilizador | Para quê |
|---|---|---|---|
| **VM** | Terminal da VM (prompt `core@xubuncore`) | `core` | `git pull`, testes automáticos, Wireshark e `tshark` |
| **CORE** | Janela do CORE (não é um terminal) | — | Iniciar a sessão e configurar as perdas na L1 |
| **broker1** | Duplo clique no nó `broker1` | `root` | Broker e captura |
| **sub1 (A)** | Duplo clique no nó `sub1` | `root` | Subscritor |
| **sub1 (B)** | **Outro** duplo clique no nó `sub1` (só em F2-3 e F2-4) | `root` | Comando da pausa |
| **pub1** | Duplo clique no nó `pub1` | `root` | Publicador e verificação dos registos |

Nos terminais dos nós, o utilizador é `root` e o `~` aponta para `/root`. Por isso, usam-se sempre caminhos completos (`/home/core/...`), nunca `~`. Os três programas não escrevem nada no ecrã: o resultado está nos registos.

### Preparação (uma vez por sessão)

**1. [VM]** Atualizar o código:

```bash
cd ~/Projeto-CC
git pull
```

**2. [CORE]** File → Open → topologia; iniciar a sessão (botão verde); **esperar ~30 s** pelo OSPF. Confirmar que a ligação **L1** (r1–r2) tem **Loss = 0** (duplo clique na ligação).

**3. [pub1]** Confirmar a conectividade (deve dar `3 received`), criar a pasta dos registos e ir para a pasta do projeto:

```bash
ping -c 3 10.0.3.20
mkdir -p /tmp/tp2
cd /home/core/Projeto-CC
```

**4. [sub1 (A)]** Criar a pasta dos registos:

```bash
mkdir -p /tmp/tp2
```

A pasta `/tmp/tp2` é apagada quando a VM reinicia. Nos testes oficiais já existe; aqui, somos nós a criá-la.

### Percursos na topologia

`pub1 → sw1 → r1 → L1 → r2 → sw3 → broker1` e `broker1 → sw3 → r2 → L1 → r1 → sw2 → sub1`. Os dois saltos atravessam a **L1**, por isso é nessa ligação que se configuram as perdas: afetam `PUBLISH` e `ACK`, nos dois saltos.

---

## T0 — Testes automáticos (unitários)

**Objetivo:** verificar os formatos binários, a delimitação TCP, a configuração e os registos, sem rede nem CORE.

| Terminal | O que se faz lá (pela ordem dos passos) |
|---|---|
| **VM** | `cd ~/Projeto-CC` → `python3 -m unittest discover -s tests -v` |

**1. [VM]** Correr os testes:

```bash
cd ~/Projeto-CC
python3 -m unittest discover -s tests -v
```

| Ficheiro | Testes | O que verifica |
|---|---|---|
| `tests/test_protocols.py` | 24 | Bytes exatos de cada cabeçalho (SubControl, `PUBLISH`, `ACK`); mensagens TCP recebidas um byte de cada vez e várias num só `recv`; datagramas truncados em qualquer ponto; volta do `seq`; distinção `PUBLISH`/`ACK` pelo tipo; envio real por sockets TCP e UDP |
| `tests/test_config.py` | 9 | Ficheiros da fase 1 e da figura 4 do enunciado; ordem das chaves repetidas; 19 ficheiros errados que têm de ser rejeitados |
| `tests/test_delivery_log.py` | 3 | Formato `<timestamp_ms> <id> <topico> <message_id>`, relógio Unix em ms e flush por linha |

**Esperado:** `Ran 36 tests` e `OK`.

**Obtido (VM, 17/11):** 36 testes, todos OK.

---

## F1 — Primeira publicação (fase 1)

| | |
|---|---|
| **Objetivo** | Uma publicação vai do publicador ao broker e chega ao subscritor; sessão TCP antes do primeiro datagrama UDP |
| **Configuração** | `configs/fase1-teste/` |
| **Carga** | 1 fluxo, 20 publicações a 5/s, `qos=1` |
| **Rede** | Sem perdas (L1 com Loss = 0) |
| **Duração** | Publicador ~6 s; subscritor 45 s; broker 60 s |

| Terminal | O que se faz lá (pela ordem dos passos) |
|---|---|
| **pub1** | apagar o registo → arrancar o publicador (passo 5) → verificar (passo 6) |
| **sub1 (A)** | apagar o registo → arrancar o subscritor (passo 4) |
| **broker1** | iniciar a captura → arrancar o broker (passo 3) → parar a captura (passo 7) |
| **VM** | abrir a captura (passo 8) |

**1. [pub1]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/pub1.log
```

**2. [sub1 (A)]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/sub1.log
```

**3. [broker1]** Iniciar a captura (carregar em Enter para voltar ao prompt) e arrancar o broker:

```bash
tcpdump -i eth0 -w /home/core/captura-fase1.pcap port 7310 or port 7311 &
/home/core/Projeto-CC/run.sh broker --id broker1 --config /home/core/Projeto-CC/configs/fase1-teste/broker1.conf
```

**4. [sub1 (A)]** Arrancar o subscritor:

```bash
/home/core/Projeto-CC/run.sh subscriber --id sub1 --config /home/core/Projeto-CC/configs/fase1-teste/sub1.conf
```

**5. [pub1]** Arrancar o publicador:

```bash
/home/core/Projeto-CC/run.sh publisher --id pub1 --config /home/core/Projeto-CC/configs/fase1-teste/pub1.conf
```

**6. [pub1]** Quando o subscritor terminar (45 s), verificar:

```bash
cd /home/core/Projeto-CC
python3 tools/check_logs.py --pub /tmp/tp2/pub1.log configs/fase1-teste/pub1.conf --sub /tmp/tp2/sub1.log configs/fase1-teste/sub1.conf
```

**7. [broker1]** Quando o broker terminar (60 s), parar a captura:

```bash
kill %1
```

**8. [VM]** Abrir a captura:

```bash
wireshark /home/core/captura-fase1.pcap &
```

**Esperado:**

```text
pub1.log: 20 publicacoes
sub1.log: 20 linhas, em falta 0, repetidas 0 em G1 (aceitavel) e 0 em G2, nao pedidas 0, desconhecidas 0
RESULTADO: OK
```

**Obtido (CORE, 11/11 e 17/11):** o resultado esperado, nas duas execuções. Captura de 17/11: 104 pacotes, 0 perdidos pelo `tcpdump`.

Na captura (execução de 11/11):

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
| **Carga** | 1 fluxo, 200 publicações a 10/s, `qos=1` |
| **Rede** | Sem perdas (L1 com Loss = 0) |
| **Ordem** | pub1 → (3 s) → sub1 (A) → (3 s) → broker1, tudo em **menos de 12 s** |

O publicador tenta ligar de 0,5 em 0,5 s durante, no máximo, `start_after + drain` segundos (2 + 10 = 12 s com `configs/fase2/`); o subscritor, durante a sua `duration`. Se o broker não aparecer nesse prazo, o processo termina com `ConnectionRefusedError`, para nunca ficar à espera para sempre (o enunciado exige que todos os processos terminem sozinhos).

| Terminal | O que se faz lá (pela ordem dos passos) |
|---|---|
| **pub1** | apagar o registo → escrever o comando → Enter **1.º** → verificar |
| **sub1 (A)** | apagar o registo → escrever o comando → Enter **2.º** |
| **broker1** | escrever o comando → Enter **3.º** |

**1. [pub1]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/pub1.log
```

**2. [sub1 (A)]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/sub1.log
```

**3. [pub1]** Escrever o comando **sem carregar em Enter**:

```bash
/home/core/Projeto-CC/run.sh publisher --id pub1 --config /home/core/Projeto-CC/configs/fase2/pub1.conf
```

**4. [sub1 (A)]** Escrever o comando **sem carregar em Enter**:

```bash
/home/core/Projeto-CC/run.sh subscriber --id sub1 --config /home/core/Projeto-CC/configs/fase2/sub1.conf
```

**5. [broker1]** Escrever o comando **sem carregar em Enter** (se um broker anterior ainda estiver a correr, **Ctrl+C** primeiro):

```bash
/home/core/Projeto-CC/run.sh broker --id broker1 --config /home/core/Projeto-CC/configs/fase2/broker1.conf
```

**6. [pub1 → sub1 (A) → broker1]** Carregar em **Enter** por esta ordem, com 2–3 s entre cada um.

**7. [pub1]** Quando o subscritor terminar (60 s depois de arrancar), verificar:

```bash
cd /home/core/Projeto-CC
python3 tools/check_logs.py --pub /tmp/tp2/pub1.log configs/fase2/pub1.conf --sub /tmp/tp2/sub1.log configs/fase2/sub1.conf
```

**8. [broker1]** O broker termina aos 90 s. Para avançar antes disso: **Ctrl+C**.

**Esperado:** nenhum erro de ligação nos terminais;

```text
pub1.log: 200 publicacoes
sub1.log: 200 linhas, em falta 0, repetidas 0 em G1 (aceitavel) e 0 em G2, nao pedidas 0, desconhecidas 0
RESULTADO: OK
```

**Obtido (CORE, 17/11):** o resultado esperado.

**Comportamento verificado (CORE, 17/11):** numa primeira tentativa, com o broker arrancado mais de 12 s depois do publicador, o publicador desistiu com `ConnectionRefusedError`, como previsto.

---

## F2-2 — Perdas na rede (G1)

| | |
|---|---|
| **Objetivo** | G1 recupera as perdas: todas as publicações chegam; as repetições são aceitáveis |
| **Configuração** | `configs/fase2/` |
| **Carga** | 1 fluxo, 200 publicações a 10/s, `qos=1`; `drain = 10` |
| **Rede** | **Loss = 20% na ligação L1**; afeta `PUBLISH` e `ACK` nos dois saltos |
| **Ordem** | broker1 → sub1 (A) → pub1 |

| Terminal | O que se faz lá (pela ordem dos passos) |
|---|---|
| **CORE** | Loss = 20 na L1 (passo 1) → Loss = 0 no fim (passo 10) |
| **pub1** | apagar o registo → arrancar o publicador (passo 6) → verificar (passo 7) |
| **sub1 (A)** | apagar o registo → arrancar o subscritor (passo 5) |
| **broker1** | iniciar a captura → arrancar o broker (passo 4) → parar a captura (passo 8) |
| **VM** | contar as retransmissões (passo 9) |

**1. [CORE]** Duplo clique na ligação **L1** (r1–r2) → **Loss (%) = 20** → aplicar.

**2. [pub1]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/pub1.log
```

**3. [sub1 (A)]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/sub1.log
```

**4. [broker1]** Iniciar a captura (carregar em Enter para voltar ao prompt) e arrancar o broker (se um broker anterior ainda estiver a correr, **Ctrl+C** primeiro):

```bash
tcpdump -i eth0 -w /home/core/captura-fase2.pcap port 7310 or port 7311 &
/home/core/Projeto-CC/run.sh broker --id broker1 --config /home/core/Projeto-CC/configs/fase2/broker1.conf
```

**5. [sub1 (A)]** Arrancar o subscritor:

```bash
/home/core/Projeto-CC/run.sh subscriber --id sub1 --config /home/core/Projeto-CC/configs/fase2/sub1.conf
```

**6. [pub1]** Arrancar o publicador:

```bash
/home/core/Projeto-CC/run.sh publisher --id pub1 --config /home/core/Projeto-CC/configs/fase2/pub1.conf
```

**7. [pub1]** Quando o subscritor terminar (60 s), verificar:

```bash
cd /home/core/Projeto-CC
python3 tools/check_logs.py --pub /tmp/tp2/pub1.log configs/fase2/pub1.conf --sub /tmp/tp2/sub1.log configs/fase2/sub1.conf
```

**8. [broker1]** Quando o broker terminar (90 s), parar a captura:

```bash
kill %1
```

**9. [VM]** Listar as retransmissões (datagramas `PUBLISH` exatamente iguais enviados mais de uma vez; o primeiro número é quantas vezes) e contá-las:

```bash
tshark -r /home/core/captura-fase2.pcap -Y "udp.length == 61" -T fields -e ip.src -e ip.dst -e udp.payload | sort | uniq -c | awk '$1 > 1' | head
tshark -r /home/core/captura-fase2.pcap -Y "udp.length == 61" -T fields -e ip.src -e ip.dst -e udp.payload | sort | uniq -d | wc -l
```

Para ver uma retransmissão no Wireshark (`wireshark /home/core/captura-fase2.pcap &`), copiar o início de um `udp.payload` da lista e usar o filtro `udp.payload contains 01:01:01:1a:00:00:00:02:00:00:00:2a` (trocando pelos bytes copiados).

**10. [CORE]** Duplo clique na **L1** → **Loss (%) = 0** → aplicar.

**Esperado:** `em falta 0`; várias publicações repetidas em G1 (o número varia de execução para execução, porque as perdas são aleatórias); `RESULTADO: OK`.

**Obtido (CORE, 15/11):**

```text
pub1.log: 200 publicacoes
sub1.log: 320 linhas, em falta 0, repetidas 74 em G1 (aceitavel) e 0 em G2, nao pedidas 0, desconhecidas 0
RESULTADO: OK
```

Captura: 1182 pacotes, 0 perdidos pelo `tcpdump`. Sem perdas, cada publicação gera 4 datagramas no broker: `PUBLISH` pub1 → broker1 (53 B), `ACK` broker1 → pub1 (10 B), cópia broker1 → sub1 (53 B) e `ACK` sub1 → broker1 (10 B).

**Origem das repetições:** (1) perde-se o `ACK` do sub1, o broker retransmite e o sub1 regista outra vez; (2) perde-se o `ACK` do broker ao pub1, o pub1 retransmite e o broker volta a entregar a publicação. Ambas são permitidas em G1. A segunda poderia ser evitada se o broker reconhecesse retransmissões do publicador pelo `seq` (melhoria prevista).

---

## F2-3 — Subscritor parado abaixo de `evict_after`

| | |
|---|---|
| **Objetivo** | Pausa de 3 s, abaixo de `evict_after` (5 s): o broker continua a retransmitir e o subscritor recupera as entregas quando é retomado |
| **Configuração** | `configs/fase2/` |
| **Carga** | 1 fluxo, 200 publicações a 10/s, `qos=1` |
| **Rede** | Sem perdas (L1 com Loss = 0) |
| **Ordem** | broker1 → sub1 (A) → pub1 → pausa de 3 s no sub1 (B), enquanto o publicador publica (~20 s) |

| Terminal | O que se faz lá (pela ordem dos passos) |
|---|---|
| **CORE** | abrir o sub1 (B) (passo 1) |
| **sub1 (B)** | escrever o comando da pausa (passo 2) → Enter logo depois do publicador (passo 8) |
| **pub1** | apagar o registo (passo 3) → arrancar o publicador (passo 7) → verificar (passo 9) |
| **sub1 (A)** | apagar o registo (passo 4) → arrancar o subscritor (passo 6) |
| **broker1** | arrancar o broker (passo 5) |

**1. [CORE]** Abrir o segundo terminal no `sub1`: **outro duplo clique no nó `sub1`**. Esse é o **sub1 (B)**; o que já existia é o **sub1 (A)**.

**2. [sub1 (B)]** Escrever o comando da pausa **sem carregar em Enter**. O comando encontra o grupo de processos do subscritor, envia-lhe `SIGSTOP`, espera 3 s e envia `SIGCONT`:

```bash
PG=$(ps -o pgid= -p $(pgrep -f "main.py subscriber") | tr -d ' '); kill -STOP -- -$PG; echo pausado; sleep 3; kill -CONT -- -$PG; echo retomado
```

**3. [pub1]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/pub1.log
```

**4. [sub1 (A)]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/sub1.log
```

**5. [broker1]** Arrancar o broker (se um broker anterior ainda estiver a correr, **Ctrl+C** primeiro):

```bash
/home/core/Projeto-CC/run.sh broker --id broker1 --config /home/core/Projeto-CC/configs/fase2/broker1.conf
```

**6. [sub1 (A)]** Arrancar o subscritor:

```bash
/home/core/Projeto-CC/run.sh subscriber --id sub1 --config /home/core/Projeto-CC/configs/fase2/sub1.conf
```

**7. [pub1]** Arrancar o publicador:

```bash
/home/core/Projeto-CC/run.sh publisher --id pub1 --config /home/core/Projeto-CC/configs/fase2/pub1.conf
```

**8. [sub1 (B)]** **Logo a seguir** ao passo 7, carregar em **Enter** no comando da pausa. Aparece `pausado` e, 3 s depois, `retomado`.

**9. [pub1]** Quando o subscritor terminar (60 s), verificar:

```bash
cd /home/core/Projeto-CC
python3 tools/check_logs.py --pub /tmp/tp2/pub1.log configs/fase2/pub1.conf --sub /tmp/tp2/sub1.log configs/fase2/sub1.conf
```

**Esperado:** `em falta 0` e `RESULTADO: OK`. Podem surgir repetições em G1, das retransmissões feitas durante a pausa.

**Obtido (CORE, 17/11):** `em falta 0`, `RESULTADO: OK`.

**Obtido (local, 127.0.0.1, 15/11, `evict_after = 3`, pausa de 1,5 s, 100 publicações):** 100 de 100 entregues, 5 repetidas em G1, `RESULTADO: OK`.

---

## F2-4 — Subscritor parado acima de `evict_after` (expulsão)

| | |
|---|---|
| **Objetivo** | Pausa de 10 s, acima de `evict_after` (5 s): o broker fecha a sessão TCP e descarta a fila; o subscritor não entrega publicações posteriores |
| **Configuração** | `configs/fase2/` |
| **Carga** | 1 fluxo, 200 publicações a 10/s, `qos=1` |
| **Rede** | Sem perdas (L1 com Loss = 0) |
| **Ordem** | broker1 → sub1 (A) → pub1 → pausa de 10 s no sub1 (B), enquanto o publicador publica (~20 s) |

| Terminal | O que se faz lá (pela ordem dos passos) |
|---|---|
| **CORE** | abrir o sub1 (B) (passo 1) |
| **sub1 (B)** | escrever o comando da pausa (passo 2) → Enter logo depois do publicador (passo 8) |
| **pub1** | apagar o registo (passo 3) → arrancar o publicador (passo 7) → verificar (passo 9) |
| **sub1 (A)** | apagar o registo (passo 4) → arrancar o subscritor (passo 6) |
| **broker1** | arrancar o broker (passo 5) |

**1. [CORE]** Abrir o segundo terminal no `sub1`: **outro duplo clique no nó `sub1`**. Esse é o **sub1 (B)**; o que já existia é o **sub1 (A)**.

**2. [sub1 (B)]** Escrever o comando da pausa **sem carregar em Enter**. O comando encontra o grupo de processos do subscritor, envia-lhe `SIGSTOP`, espera 10 s e envia `SIGCONT`:

```bash
PG=$(ps -o pgid= -p $(pgrep -f "main.py subscriber") | tr -d ' '); kill -STOP -- -$PG; echo pausado; sleep 10; kill -CONT -- -$PG; echo retomado
```

**3. [pub1]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/pub1.log
```

**4. [sub1 (A)]** Apagar o registo anterior:

```bash
rm -f /tmp/tp2/sub1.log
```

**5. [broker1]** Arrancar o broker (se um broker anterior ainda estiver a correr, **Ctrl+C** primeiro):

```bash
/home/core/Projeto-CC/run.sh broker --id broker1 --config /home/core/Projeto-CC/configs/fase2/broker1.conf
```

**6. [sub1 (A)]** Arrancar o subscritor:

```bash
/home/core/Projeto-CC/run.sh subscriber --id sub1 --config /home/core/Projeto-CC/configs/fase2/sub1.conf
```

**7. [pub1]** Arrancar o publicador:

```bash
/home/core/Projeto-CC/run.sh publisher --id pub1 --config /home/core/Projeto-CC/configs/fase2/pub1.conf
```

**8. [sub1 (B)]** **Logo a seguir** ao passo 7, carregar em **Enter** no comando da pausa. Aparece `pausado` e, 10 s depois, `retomado`.

Logo depois do `retomado`, o subscritor **termina sozinho** no **sub1 (A)**, muito antes dos 60 s, porque o broker fechou a sessão. O publicador continua e termina normalmente.

**9. [pub1]** Quando o publicador terminar, verificar:

```bash
cd /home/core/Projeto-CC
wc -l /tmp/tp2/pub1.log /tmp/tp2/sub1.log
tail -3 /tmp/tp2/sub1.log
python3 tools/check_logs.py --pub /tmp/tp2/pub1.log configs/fase2/pub1.conf --sub /tmp/tp2/sub1.log configs/fase2/sub1.conf
```

**Esperado:** o `pub1.log` com 200 linhas e o `sub1.log` com bastante menos, terminando em publicações de pouco antes da pausa. O `check_logs.py` indica publicações em falta (`FALHOU`), o que, **neste teste, é o resultado correto**: o subscritor foi expulso.

**Obtido (local, 127.0.0.1, 15/11, `evict_after = 3`, pausa de 6 s, 100 publicações):** o sub1 registou as publicações 1 a 20 (anteriores à pausa) e nenhuma depois. Tempo até à expulsão, medido pelo fecho do socket no broker: **3,05 s** depois do `SIGSTOP` (critério: nem antes nem muito depois de `evict_after`).

**CORE:** por fazer.

---

## Problemas comuns

| Sintoma | Terminal | Causa | Solução |
|---|---|---|---|
| `OSError: [Errno 98] Address already in use` | broker1 | Um broker anterior ainda está a correr (dura 90 s) | **Ctrl+C** no broker1 e arrancar outra vez |
| `ConnectionRefusedError` | pub1 | O broker arrancou mais de `start_after + drain` segundos depois | Arrancar o broker dentro do prazo (ver F2-1) |
| `FileNotFoundError` com `/root/...` | qualquer nó | Usou-se `~` num terminal de nó | Usar `/home/core/...` |
| `ps: ... list of process IDs must follow -p` | sub1 (B) | O subscritor ainda não estava a correr nesse nó | Arrancar o subscritor no sub1 (A) e repetir |
| `pub1.log: 20 publicacoes` num teste da fase 2 | pub1 | O registo é de um teste anterior: o publicador não chegou a publicar | Ver o erro no terminal do pub1 |
| `ping` falha logo depois de iniciar a sessão | pub1 | O OSPF ainda não convergiu | Esperar ~30 s e repetir |
| `git pull` recusado por causa de `__pycache__` | VM | Ficheiros `.pyc` antigos alterados localmente | `git restore src/common/__pycache__/` e repetir o `git pull` |
