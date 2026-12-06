# Testes — Fases 1 a 4

Para cada teste: objetivo, configuração, carga, condições de rede, como se corre, resultado esperado e resultado obtido. As configurações estão em `configs/`, as saídas de cada execução em `resultados/` e as capturas em `captures/`.

**Como se correm.** Os testes no CORE correm-se com o script `demo/teste.sh`, num **só terminal da VM**. O script não faz parte do sistema: arranca cada papel pelo `run.sh`, exatamente como o banco de testes (`./run.sh <papel> --id <id> --config <ficheiro>`), mas dentro do nó certo do CORE (com o `vcmd`), pela ordem e com os tempos certos; faz as pausas (`SIGSTOP`/`SIGCONT` ao grupo de processos) e as capturas; e no fim compara os registos com `tools/check_logs.py`. As perdas e os atrasos configuram-se à mão no CORE: o script diz o que é preciso e mostra o que está realmente configurado em cada ligação.

**Mecanismo de fiabilidade:** selective repeat com uma janela de congestão ao estilo do TCP Reno (`src/common/reliability.py`), em todos os percursos UDP: publicador → broker, broker → cada subscritor e broker → cada broker vizinho (uma janela por destino). Slow start até `ssthresh` (8), depois congestion avoidance (máximo 32); perdas detetadas por fast retransmit (ACK de publicações posteriores; janela a metade) ou por timeout (janela a 1, temporizador a dobrar). O temporizador é calculado a partir do RTT medido (Jacobson/Karels) e fica entre **0,05 s e 0,5 s** (desde 04/12; antes, 0,2 s e 1 s — ver F3-2). O broker reconhece retransmissões de quem lhe envia publicações (o mesmo `seq` do mesmo emissor): volta a confirmar, mas não as reencaminha outra vez (desde 04/12).

## Resumo

| Teste | O que prova | Rede no CORE | Comando | Esperado |
|---|---|---|---|---|
| T0 | Formatos, delimitação TCP, configuração, registos, tópicos e janela | — | `python3 -m unittest discover -s tests -v` | 57 testes OK |
| F1 | Uma publicação vai do publicador ao subscritor através do broker | sem perdas | `bash demo/teste.sh f1` | OK |
| F2-1 | Os clientes esperam pelo broker (arrancam antes dele) | sem perdas | `f2-1` | OK |
| F2-2 | G1 recupera 20% de perdas | L1: Loss 20 | `f2-2` | OK |
| F2-3 | Subscritor parado 3 s (< `evict_after`): recupera | sem perdas | `f2-3` | OK |
| F2-4 | Subscritor parado 10 s (> `evict_after`): é expulso | sem perdas | `f2-4` | expulso (falta o que veio depois) |
| F2-5 | Janela deslizante: slow start na captura | L1: Delay 50000 µs | `f2-5` | 1 → 2 → 4 → 8 por RTT |
| F3-1 | Seletividade e filtros sobrepostos (3 publicadores, 4 subscritores) | sem perdas | `f3-1` | OK; uma cópia por publicação |
| F3-2 | G1 e G2 com perdas: completo, G2 sem duplicados | L1: Loss 20 | `f3-2` | OK |
| F3-3 | Um subscritor parado não atrasa os outros | sem perdas | `f3-3` (e `f3-3 10`) | OK |
| F4-0 | Sessões só entre brokers vizinhos | sem perdas | `f4-0` | b1→b2 e b2→b3 |
| F4-1 | Dois saltos de broker, subscrição a meio, cancelamento, custo por ligação | sem perdas | `f4-1` | OK; 0 datagramas sem interessados |
| F4-2 | O mesmo com perdas entre brokers | L2 e L3: Loss 20 | `f4-2` | OK |

---

## Antes de começar

### Preparação (uma vez por sessão)

**1. [CORE]** File → Open → `topology/topologiaTP2Diogo.xml`; iniciar a sessão (botão verde); **esperar ~30 s** pelo OSPF. Confirmar que todas as ligações estão sem perdas nem atraso.

**2. [VM]** Num terminal normal da VM (prompt `core@xubuncore`, não o terminal de um nó):

```bash
cd ~/Projeto-CC
git pull
mkdir -p resultados
```

### Como se corre um teste

```bash
bash demo/teste.sh                              # lista os testes
bash demo/teste.sh f3-1 | tee resultados/f3-1.txt
```

O script:

1. diz o que é preciso configurar no CORE e espera pelo **Enter**; depois mostra o que está realmente configurado (lido do `netem` de cada router), por exemplo `L1: r1->r2: loss 20%  r2->r1: loss 20%`;
2. apaga os registos anteriores (`/tmp/tp2/*.log`) e, se o teste tiver captura, arranca o `tcpdump` no broker (`/tmp/tp2/capturas/<teste>.pcap`);
3. arranca os brokers, depois os subscritores; **espera que cada subscritor tenha a sessão e as subscrições confirmadas** (WELCOME e um SUBACK por `subscribe`, contados pelos bytes recebidos na ligação TCP); só então arranca os publicadores;
4. nos testes de pausa, envia `SIGSTOP` e depois `SIGCONT` ao grupo de processos do subscritor, no segundo certo;
5. espera que todos terminem sozinhos (`duration`/`drain`) e mostra o que cada processo escreveu no terminal (os brokers escrevem as sessões com vizinhos);
6. corre o `tools/check_logs.py` com os registos e as configurações de todos os publicadores e subscritores.

Se um teste ficar preso ou for interrompido (Ctrl+C), `bash demo/teste.sh parar` termina tudo o que tenha ficado a correr, em todos os nós.

### Percursos na topologia

| Quem | Liga-se a | Atravessa |
|---|---|---|
| pub1–pub3 (sw1, r1), sub1–sub6 (sw2, r1) | broker1 (sw3, r2) | **L1** (r1–r2) |
| broker1 (r2) | broker2 (sw4, r3) | **L2** (r2–r3) |
| broker2 (r3) | broker3 (sw5, r4) | **L3** (r3–r4) |
| clientes (r1) | broker3 (r4) | **L4** (r4–r1) |

Nas fases 1 a 3 há um só broker (broker1) e todo o tráfego atravessa a **L1**: é aí que se põem as perdas e os atrasos. Na fase 4, as ligações entre brokers são a **L2** e a **L3**.

### O que diz o `check_logs.py`

Para cada subscritor: `em falta` (publicações pedidas que não chegaram), `repetidas em G1` (aceitáveis), `repetidas em G2` (erro), `nao pedidas` (erro: chegou um tópico que o subscritor não pediu), `desconhecidas` (erro: nenhum publicador publicou aquilo). A garantia de cada entrega é o maior `qos` dos filtros do subscritor que correspondem ao tópico, limitado pelo `qos` do fluxo. Para tópicos cobertos por ações `at`, não se contam faltas nem entregas não pedidas (dependem do instante da ação).

---

## T0 — Testes automáticos (unitários)

**Objetivo:** verificar formatos, delimitação, configuração, registos, tópicos e a janela, sem rede nem CORE.

**1. [VM]**

```bash
cd ~/Projeto-CC
python3 -m unittest discover -s tests -v
```

| Ficheiro | Testes | O que verifica |
|---|---|---|
| `tests/test_protocols.py` | 24 | Bytes exatos de cada cabeçalho (SubControl, `PUBLISH`, `ACK`); mensagens TCP recebidas um byte de cada vez e várias num só `recv`; datagramas truncados; volta do `seq`; distinção `PUBLISH`/`ACK` pelo tipo; envio real por sockets TCP e UDP |
| `tests/test_config.py` | 9 | Ficheiros da fase 1 e da figura 4 do enunciado; ordem das chaves repetidas; ficheiros errados que têm de ser rejeitados |
| `tests/test_delivery_log.py` | 3 | Formato `<timestamp_ms> <id> <topico> <message_id>`, relógio Unix em ms e flush por linha |
| `tests/test_topics.py` | 4 | Tópicos de 3 níveis e filtros completos ou `prefixo/*` (1 ou 2 níveis) válidos; 10 tópicos e 10 filtros inválidos rejeitados |
| `tests/test_reliability.py` | 17 | A `SendWindow` com o relógio passado à mão: slow start, congestion avoidance, máximo, ACK fora de ordem e repetidos, timeout, fast retransmit, um corte por episódio, RTT e Karn, volta do `seq`, uma publicação perdida não bloqueia as seguintes, e uma simulação de 200 publicações com 20% de perdas nos dados e nos ACK |

**Esperado:** `Ran 57 tests` e `OK`. **Obtido (06/12):** 57 testes OK.

---

## Fase 1

### F1 — Primeira publicação

| | |
|---|---|
| **Objetivo** | Uma publicação vai do publicador ao broker e chega ao subscritor; a sessão TCP fica estabelecida antes do primeiro datagrama UDP |
| **Configuração** | `configs/fase1/` (broker1, sub1, pub1) |
| **Carga** | 1 publicação, `qos=1` |
| **Rede** | Sem perdas |
| **Comando** | `bash demo/teste.sh f1 \| tee resultados/f1.txt` |

**Esperado:** `pub1.log: 1 publicacoes`, `sub1.log: 1 linhas, em falta 0`, `RESULTADO: OK`.

**Obtido:** OK (CORE, 11/11 e 17/11; com o script, 04/12).

**Na captura** (`captures/captura-fase1.pcap`, 11/11):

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

## Fase 2

Configuração comum: `configs/fase2/` — broker1 (`duration = 90`, `evict_after = 5`), sub1 (`north/station7/temperature qos=1`, `duration = 60`), pub1 (200 publicações a 10/s, `start_after = 2`, `drain = 10`).

### F2-1 — Publicador e subscritor arrancam antes do broker

| | |
|---|---|
| **Objetivo** | Os clientes tentam ligar-se de 0,5 em 0,5 s até o broker estar à escuta (o publicador até `start_after + drain`, o subscritor até à sua `duration`) |
| **Ordem** | pub1, sub1 1 s depois, broker1 2 s depois |
| **Rede** | Sem perdas |
| **Comando** | `bash demo/teste.sh f2-1 \| tee resultados/f2-1.txt` |

**Esperado:** 200/200, `RESULTADO: OK`. **Obtido:** OK (CORE, 17/11 e 29/11).

### F2-2 — Perdas na rede (G1)

| | |
|---|---|
| **Objetivo** | G1 recupera as perdas nos dois saltos (publicador → broker e broker → subscritor), nos dados e nos ACK |
| **Rede** | **L1 com Loss = 20** (nos dois sentidos) |
| **Comando** | `bash demo/teste.sh f2-2 \| tee resultados/f2-2.txt` |

**Esperado:** `em falta 0`, algumas publicações repetidas em G1 (o número varia), `RESULTADO: OK`. No fim, voltar a pôr a L1 com Loss = 0.

**Obtido:** OK (CORE, 15/11 sem janela: 74 repetidas em G1; 29/11 com a janela).

**Origem das repetições em G1:** perde-se o `ACK` do subscritor, o broker retransmite e o subscritor regista outra vez. Até 04/12 havia uma segunda origem: perdia-se o `ACK` do broker ao publicador, o publicador retransmitia e o broker voltava a entregar a publicação. Desde 04/12 o broker reconhece essas retransmissões pelo `seq` e já não as reencaminha, por isso há menos repetições do que nas execuções anteriores.

**Na captura** (`captures/captura-fase2.pcap`): sem perdas, cada publicação gera 4 datagramas no broker — `PUBLISH` pub1 → broker1 (53 B), `ACK` broker1 → pub1 (10 B), cópia broker1 → sub1 (53 B) e `ACK` sub1 → broker1 (10 B). Com perdas, uma retransmissão é um `PUBLISH` com o mesmo `seq`. Para a encontrar no Wireshark, copiar o início de um `udp.payload` e filtrar com `udp.payload contains 01:01:01:1a:00:00:00:02:00:00:00:2a` (trocando pelos bytes copiados).

### F2-3 — Subscritor parado abaixo de `evict_after`

| | |
|---|---|
| **Objetivo** | Um subscritor parado 3 s (`evict_after = 5`) não é expulso e recebe tudo quando retoma |
| **Pausa** | `SIGSTOP` ao grupo de processos do sub1 6 s depois de o publicador arrancar; `SIGCONT` 3 s depois |
| **Rede** | Sem perdas |
| **Comando** | `bash demo/teste.sh f2-3 \| tee resultados/f2-3.txt` |

**Esperado:** `em falta 0`, `RESULTADO: OK`. **Obtido:** OK (CORE, 17/11 e 29/11).

### F2-4 — Subscritor parado acima de `evict_after` (expulsão)

| | |
|---|---|
| **Objetivo** | Um subscritor parado 10 s é expulso ~5 s depois (`evict_after`), nem antes nem muito depois; não recebe nada criado depois da expulsão |
| **Pausa** | `SIGSTOP` 6 s depois de o publicador arrancar; `SIGCONT` 10 s depois |
| **Rede** | Sem perdas |
| **Comando** | `bash demo/teste.sh f2-4 \| tee resultados/f2-4.txt` |

**Esperado:** o `check_logs` mostra **publicações em falta no sub1** — as publicadas depois da expulsão — e `RESULTADO: FALHOU`. É o resultado certo: o registo do sub1 acaba em publicações anteriores à pausa.

**Obtido:** o resultado esperado (CORE, 29/11). Medido localmente (127.0.0.1, 29/11, dois subscritores, pausa de 9 s): o sub1 foi expulso **5,09 s** depois do `SIGSTOP` e ficou com as 30 publicações anteriores; o sub2 recebeu as 200 sem atraso.

### F2-5 — Janela deslizante: o slow start visto na captura

| | |
|---|---|
| **Objetivo** | Ver na captura a janela a crescer: 1, 2, 4, 8… `PUBLISH` por RTT |
| **Configuração** | `configs/fase2/pub1-janela.conf`: 200 publicações a **100/s**, para haver sempre publicações à espera de lugar na janela |
| **Rede** | **L1 com Delay = 50000 µs** (50 ms em cada sentido; RTT ≈ 100 ms) e Loss = 0 |
| **Comando** | `bash demo/teste.sh f2-5 \| tee resultados/f2-5.txt` |

O script mostra no fim os primeiros datagramas entre o pub1 e o broker1. No fim, voltar a pôr o Delay a 0.

**Esperado:** `RESULTADO: OK`; os `PUBLISH` do pub1 (53–54 B) saem em grupos separados por ~1 RTT: 1, 2, 4, 8, e depois a janela cresce +1 por RTT.

**Obtido (CORE, 29/11: `RESULTADO: OK`, 200/200; captura de 06/12, `captures/captura-f2-5.pcap`):**

| Instante (s) | `PUBLISH` pub1 → broker1 | Janela |
|---|---|---|
| 0,000 | 1 | 1 |
| 0,111 | 2 | 2 |
| 0,214 | 4 | 4 |
| 0,318 | 8 | 8 (`ssthresh`) |
| 0,422 | 8+ | congestion avoidance |

A captura é feita no broker, por isso cada `ACK` aparece logo a seguir ao `PUBLISH` que confirma; o RTT de ~0,104 s vê-se entre grupos. Os temporizadores novos (mínimo 0,05 s) não provocam retransmissões aqui, porque o temporizador acompanha o RTT medido.

---

## Fase 3

Configuração: `configs/fase3/` — um broker1, três publicadores e quatro subscritores (ver `configs/fase3/README.md`).

| Nó | Publica / subscreve | Recebe (esperado) |
|---|---|---|
| pub1 | `north/station7/temperature` qos=1 (200 a 10/s) e `north/station7/humidity` qos=2 (100 a 5/s), **em paralelo** | — |
| pub2 | `north/station8/temperature` qos=2 (100 a 5/s) | — |
| pub3 | `south/station1/temperature` qos=1 (100) e `south/station2/humidity` qos=1 (50) | — |
| sub1 | `north/station7/*` qos=2 | 200 temperatura (G1, limitada pelo fluxo) + 100 humidade (G2) = 300 |
| sub2 | `north/*` qos=1 **e** `north/station7/humidity` qos=2 (sobrepostos) | 200 + 100 (G2) + 100 = 400, uma cópia de cada |
| sub3 | `south/station1/temperature` qos=1 | 100 |
| sub4 | `north/station8/temperature` qos=2 | 100 (G2) |

`south/station2/humidity` não tem interessados.

### F3-1 — Seletividade e filtros sobrepostos

| | |
|---|---|
| **Objetivo** | Cada subscritor recebe só o que pediu; com filtros sobrepostos, uma só cópia de cada publicação; o tópico sem interessados não é enviado a ninguém |
| **Rede** | Sem perdas |
| **Comando** | `bash demo/teste.sh f3-1 \| tee resultados/f3-1.txt` |

**Esperado:** `RESULTADO: OK`; na contagem da captura, `PUBLISH` do broker1 para cada subscritor: sub1 (10.0.2.31) 300, sub2 (.32) 400, sub3 (.33) 100, sub4 (.34) 100; 0 datagramas do broker com `south/station2`.

**Obtido (CORE, 06/12, contagem na captura `captures/captura-f3-1.pcap`):**

| Destino | `PUBLISH` do broker1 | Esperado |
|---|---|---|
| sub1 (10.0.2.31) | 300 | 300 |
| sub2 (10.0.2.32) | **400** | 400 (não 500: uma cópia, apesar dos dois filtros) |
| sub3 (10.0.2.33) | 100 | 100 |
| sub4 (10.0.2.34) | 100 | 100 |
| com `south/station2` | **0** | 0 (os 50 do pub3 chegam ao broker e são confirmados, mas ninguém os pediu) |

### F3-2 — G1 e G2 com perdas

| | |
|---|---|
| **Objetivo** | Com perdas, todos recebem tudo; G2 sem nenhum duplicado no registo; G1 com repetições |
| **Rede** | **L1 com Loss = 20** |
| **Comando** | `bash demo/teste.sh f3-2 \| tee resultados/f3-2.txt` |

**Esperado:** `em falta 0` em todos, `repetidas … 0 em G2` em todos, `RESULTADO: OK`. **Obtido (CORE, 06/12, `resultados/f3-2.txt`):** `RESULTADO: OK`.

| Subscritor | Linhas no registo | Em falta | Repetidas em G1 | Repetidas em G2 |
|---|---|---|---|---|
| sub1 | 364 | 0 | 47 | 0 |
| sub2 | 471 | 0 | 54 | 0 |
| sub3 | 118 | 0 | 18 | 0 |
| sub4 (só G2) | 100 | 0 | 0 | 0 |

As repetições em G1 vêm só do salto broker → subscritor (ACK do subscritor perdido); o sub4, só com G2, regista cada publicação uma vez, apesar de também receber retransmissões.

**Experiência com 30% de perdas (CORE, 04/12).** Foi o que levou a mudar os temporizadores:

| Execução | O que aconteceu |
|---|---|
| Temporizador entre 0,2 s e 1 s | **FALHOU**: o sub3 foi **expulso** aos 16 s (5 s sem um ACK que confirmasse: com 1 s de temporizador só há ~5 tentativas em 5 s, e com 30% em cada sentido 51% das tentativas falham — 0,51⁵ ≈ 3,5%); e o sub1 e o sub2 terminaram a `duration` com a fila ainda por esvaziar (a janela passava o tempo cheia de publicações perdidas à espera do temporizador de 0,2–1 s) |
| Temporizador entre 0,05 s e 0,5 s | sub2, sub3 e sub4 completos, 0 duplicados em G2, nenhuma expulsão. O sub1 ficou sem as primeiras publicações: o seu `HELLO` perdeu-se duas vezes e o TCP só o repetiu 3 s e 6 s depois, por isso a subscrição só chegou ao broker aos 10 s (as publicações anteriores não lhe eram devidas). O script passou a esperar pelas subscrições antes de arrancar os publicadores |
| O mesmo, com o script a esperar | o TCP do sub1 demorou 25 s a estabelecer a sessão; os subscritores (`duration = 60`) terminaram antes de a fila do sub1 esvaziar: faltaram-lhe as últimas 86. Sub2, sub3 e sub4 completos |

**Conclusão:** com 30% de perdas em cada sentido o sistema mantém as garantias (nenhum duplicado em G2, nenhuma entrega indevida, nenhuma expulsão de um subscritor ativo), mas o débito por subscritor desce e o próprio SubControl (TCP) pode demorar dezenas de segundos a estabelecer a sessão; com `duration = 60` o subscritor pode terminar antes de a fila esvaziar. Até 20% recupera tudo.

### F3-3 — Um subscritor parado não atrasa os outros

| | |
|---|---|
| **Objetivo** | Com o sub3 parado, os outros continuam a receber ao mesmo ritmo (cada subscritor tem a sua janela e a sua fila) |
| **Pausa** | `SIGSTOP` ao sub3 6 s depois de os publicadores arrancarem, durante 3 s (`f3-3`) ou 10 s (`f3-3 10`) |
| **Rede** | Sem perdas |
| **Comando** | `bash demo/teste.sh f3-3 \| tee resultados/f3-3.txt` e `bash demo/teste.sh f3-3 10 \| tee resultados/f3-3-10.txt` |

O script mostra, para cada subscritor, o maior intervalo entre duas entregas seguidas.

**Esperado:** com 3 s, `RESULTADO: OK`, e o maior intervalo do sub3 ≈ a pausa; o dos outros fica muito abaixo da pausa e igual com e sem ela. Com 10 s, só o sub3 tem publicações em falta (foi expulso); os outros ficam completos.

**Obtido (CORE, 06/12, `resultados/f3-3.txt` e `resultados/f3-3-10.txt`):**

| | Pausa de 3 s | Pausa de 10 s |
|---|---|---|
| sub1 | 300, completo; maior intervalo 519 ms | 300, completo; 377 ms |
| sub2 | 400, completo; 517 ms | 400, completo; 374 ms |
| sub4 | 100, completo; 558 ms | 100, completo; 471 ms |
| sub3 | 115 linhas (2 repetidas em G1), completo; **3146 ms** | **20 entregas e 80 em falta: expulso** |
| Resultado | `RESULTADO: OK` | `FALHOU` só por causa do sub3 (esperado) |

Os maiores intervalos do sub1, sub2 e sub4 (0,4–0,6 s) não dependem da pausa — são da mesma ordem com 3 s e com 10 s, e muito menores do que ela —, por isso a paragem do sub3 não os atrasou. Com 3 s, o sub3 recuperou tudo quando retomou; com 10 s foi expulso e deixou de receber, sem afetar os outros.

---

## Fase 4

Três brokers em linha: broker1 (10.0.3.20) — broker2 (10.0.4.20) — broker3 (10.0.5.20). Cada um só tem os vizinhos imediatos em `peer`. Configuração: `configs/fase4/` (ver `configs/fase4/README.md`).

| Nó | Broker | Publica / subscreve | Esperado |
|---|---|---|---|
| pub1 | broker1 | `north/station7/temperature` qos=1 (200), `north/station7/humidity` qos=2 (100) | — |
| pub2 | broker1 | `south/station2/humidity` qos=1 (100, **ninguém o pede**), `north/station8/temperature` qos=1 (100) | — |
| pub3 | broker3 | `south/station1/temperature` qos=1 (100) | — |
| sub1 | broker1 | `south/station1/temperature` | 100, do pub3 (broker3 → broker2 → broker1) |
| sub2 | broker2 | `north/station7/humidity` qos=2 | 100 em G2 (um salto de broker) |
| sub3 | broker3 | `north/station7/*` qos=2 | 300 (dois saltos de broker) |
| sub4 | broker3 | `at = 10 subscribe=north/station8/temperature`, `at = 20 unsubscribe=…` | só as publicadas nesse intervalo |

**Encaminhamento:** propagação de subscrições. Um broker anuncia a cada vizinho, com `SUBSCRIBE`/`UNSUBSCRIBE` do SubControl, os filtros dos seus subscritores e dos **outros** vizinhos (split horizon); um vizinho fica na tabela de subscrições como se fosse um subscritor. Cada publicação vai aos subscritores locais e aos vizinhos que anunciaram um filtro correspondente, nunca de volta ao vizinho de onde veio.

**Medição por ligação:** `python3 tools/ligacoes.py <captura>` conta, em cada sentido de cada par de brokers, os pacotes IP, os `PUBLISH` por tópico (e quantas publicações distintas), os `ACK`, as mensagens SubControl (sem contar retransmissões TCP) e os segmentos TCP retransmitidos. Os testes F4-1 e F4-2 capturam no **broker2**, que vê as duas ligações.

### F4-0 — Sessões entre brokers vizinhos

| | |
|---|---|
| **Objetivo** | Cada broker só estabelece sessão com os vizinhos da configuração; quando ambos se indicam como vizinhos, só um inicia (o de endereço de controlo menor), por isso há uma só sessão por par; quem arranca primeiro tenta de 0,5 em 0,5 s até o vizinho estar à escuta |
| **Ordem** | broker1 e broker3; broker2 2 s depois; o script termina os três 4 s depois |
| **Comando** | `bash demo/teste.sh f4-0 \| tee resultados/f4-0.txt` |

**Esperado e obtido (CORE, 04/12; as mesmas sessões aparecem no F4-1 e no F4-2 de 06/12):**

```text
broker1: sessao 1 com o vizinho 10.0.4.20:7310 (ligamos nos)
broker2: sessao 1 com o vizinho 10.0.5.20:7310 (ligamos nos)
broker2: sessao 1 com vizinho broker1 10.0.3.20 : 7310 (ligou se a nos)
broker3: sessao 1 com vizinho broker2 10.0.4.20 : 7310 (ligou se a nos)
```

Nenhuma sessão entre broker1 e broker3. As duas "sessão 1" do broker2 são números de espaços diferentes: a com o broker1 foi atribuída pelo broker2, a com o broker3 pelo broker3 (quem aceita a ligação atribui o `session_id`).

### F4-1 — Dois saltos de broker, subscrição a meio e cancelamento

| | |
|---|---|
| **Objetivo** | Publicações atravessam dois saltos de broker com a garantia pedida, nos dois sentidos; uma subscrição feita durante a execução num broker distante começa a receber; um cancelamento deixa de ser encaminhado; um tópico sem interessados não sai do broker do publicador |
| **Rede** | Todas as ligações sem perdas |
| **Comando** | `bash demo/teste.sh f4-1 \| tee resultados/f4-1.txt` |

**Esperado:** `RESULTADO: OK`; o sub4 só com `north/station8/temperature` de uma faixa de `message_id`; `south/station2/humidity` em nenhuma ligação entre brokers.

**Obtido (CORE, 06/12, `resultados/f4-1.txt`, `captures/captura-f4-1.pcap`):** `RESULTADO: OK` — sub1 100 (do pub3, dois saltos no sentido broker3 → broker1), sub2 100 (G2, 0 duplicados), sub3 300 (dois saltos), sub4 50 de `north/station8/temperature`, com `message_id` de 70 a 168 (só o intervalo em que esteve subscrito). Tráfego entre brokers:

| Sentido | `PUBLISH` (distintas) | `ACK` | SubControl |
|---|---|---|---|
| broker1 → broker2 | 350 (350): 200 `north/station7/temperature`, 100 `north/station7/humidity`, 50 `north/station8/temperature` | 100 | HELLO 1, SUBSCRIBE 1, UNSUBSCRIBE 1, SUBACK 3, UNSUBACK 3 |
| broker2 → broker1 | 100 (100): `south/station1/temperature` | 350 | WELCOME 1, SUBSCRIBE 3, UNSUBSCRIBE 3, SUBACK 1, UNSUBACK 1 |
| broker2 → broker3 | 350 (350): os mesmos três tópicos | 100 | HELLO 1, SUBSCRIBE 2, UNSUBSCRIBE 2, SUBACK 2, UNSUBACK 2 |
| broker3 → broker2 | 100 (100): `south/station1/temperature` | 350 | WELCOME 1, SUBSCRIBE 2, UNSUBSCRIBE 2, SUBACK 2, UNSUBACK 2 |

- **`south/station2/humidity`: 0 datagramas** entre brokers (não saiu do broker1).
- **`north/station8/temperature`: 50 de 100**, e só entre os 12,3 s e os 22,1 s da captura — o intervalo em que o sub4 o subscreveu (aos 10 s e aos 20 s do seu arranque, que foi ~2 s depois do início da captura).
- Cada publicação atravessa **uma vez** cada ligação de que precisa: é o mínimo possível.
- Os `UNSUBSCRIBE` no fim são os subscritores a terminar (`duration = 60`, antes dos brokers): os filtros deixam de ser precisos e os brokers avisam os vizinhos.

**Comparação com flooding** (calculada a partir das cargas; não implementado): com flooding com split horizon, cada publicação atravessaria todas as ligações no sentido de afastamento do publicador:

| Sentido | Flooding | Propagação (medido) | Diferença |
|---|---|---|---|
| broker1 → broker2 e broker2 → broker3 (cada) | 500 (pub1 300 + pub2 200) | 350 | −150 datagramas de dados (e −150 ACK) |
| broker3 → broker2 e broker2 → broker1 (cada) | 100 | 100 | 0 |
| Controlo por ligação | 0 | 16 mensagens SubControl (8 em cada sentido) | +16 |

Aqui a propagação compensa: 16 mensagens de controlo por ligação poupam 150 publicações e 150 confirmações em cada uma. Deixa de compensar quando as subscrições mudam mais vezes do que as publicações que se poupam — por exemplo, muitos subscritores a entrar e sair para tópicos com poucas publicações.

### F4-2 — Perdas entre brokers

| | |
|---|---|
| **Objetivo** | O mesmo que F4-1, com perdas nas ligações entre brokers: as janelas por vizinho recuperam, e as retransmissões não se multiplicam nos saltos seguintes |
| **Rede** | **L2 e L3 com Loss = 20** (L1 e L4 a 0) |
| **Comando** | `bash demo/teste.sh f4-2 \| tee resultados/f4-2.txt` |

**Esperado:** `RESULTADO: OK`, 0 duplicados em G2. No fim, voltar a pôr L2 e L3 a 0.

**Obtido (CORE, 04/12):** `RESULTADO: OK` — sub1 100, sub2 100 (G2, 0 duplicados), sub3 300, sub4 48 (`message_id` 70 a 164). Na ligação broker2 → broker3, 322 `PUBLISH` de `north/station7/temperature` para 200 publicações (~1,6 transmissões por publicação: com 20% em cada sentido falham 1 − 0,8 × 0,8 = 36% das tentativas, 1/0,64 ≈ 1,56). `south/station2/humidity` ausente de todas as ligações.

**Obtido (CORE, 06/12, `resultados/f4-2.txt`):** `RESULTADO: OK` — sub1 100, sub2 100 (G2, 0 duplicados), sub3 300, sub4 50 (`message_id` 56 a 154). **Nesta execução só a L2 tinha perdas** (a linha `Rede lida do CORE` mostra a L3 sem perdas). Na L2, o broker2 recebeu 443 `PUBLISH` do broker1 para 350 publicações distintas e enviou-lhe 168 para 100; houve também 4 segmentos TCP retransmitidos (SubControl). Na L3, sem perdas, cada publicação passou uma só vez (350 para 350): as retransmissões da L2 **não se propagaram** ao salto seguinte, porque o broker2 as reconheceu pelo `seq` e só as confirmou.

**Como ler os números:** a captura é feita no broker2. O que sai do broker2 é contado antes de atravessar a ligação com perdas (inclui o que depois se perdeu); o que chega ao broker2 é contado depois (só o que sobreviveu). Por isso os dois sentidos não batem certo um com o outro.

---

## Arranque manual (sem o script)

Na demonstração pode ser pedido para arrancar um nó à mão. Num terminal do nó (duplo clique no nó, utilizador `root`; usar sempre caminhos completos, nunca `~`):

```bash
mkdir -p /tmp/tp2
/home/core/Projeto-CC/run.sh broker --id broker1 --config /home/core/Projeto-CC/configs/fase3/broker1.conf
/home/core/Projeto-CC/run.sh subscriber --id sub1 --config /home/core/Projeto-CC/configs/fase3/sub1.conf
/home/core/Projeto-CC/run.sh publisher --id pub1 --config /home/core/Projeto-CC/configs/fase3/pub1.conf
```

Ordem: broker, subscritores, publicadores. Pausar um subscritor (noutro terminal do mesmo nó): `kill -STOP -<pgid>` e `kill -CONT -<pgid>`, com o grupo de processos dado por `ps -o pgid= -p $(pgrep -f "main.py subscriber --id sub1")`. Verificar (num terminal da VM):

```bash
cd ~/Projeto-CC
python3 tools/check_logs.py --pub /tmp/tp2/pub1.log configs/fase3/pub1.conf --sub /tmp/tp2/sub1.log configs/fase3/sub1.conf
```

Captura no broker: `tcpdump -i eth0 -w /tmp/tp2/capturas/manual.pcap tcp or udp` (parar com Ctrl+C).

---

## Problemas comuns

| Sintoma | Causa | Solução |
|---|---|---|
| `bash: ./demo/teste.sh: Permission denied` | Sem permissão de execução | `bash demo/teste.sh …` |
| `Nao encontrei nenhuma sessao do CORE` | A sessão do CORE não está a correr | Iniciar a sessão (botão verde) |
| `AVISO: subscricao ainda nao confirmada` | O subscritor não conseguiu a sessão em 30 s (muitas perdas, ou o broker falhou) | Ver no fim o que cada processo escreveu no terminal |
| `OSError: [Errno 98] Address already in use` | Um broker anterior ainda está a correr | `bash demo/teste.sh parar` |
| `ConnectionRefusedError` nos clientes | O broker não arrancou ou terminou com um erro | Ver o que o broker escreveu no terminal |
| A linha `Rede lida do CORE` não mostra o que o teste pede | A perda ou o atraso não foi aplicado à ligação certa | Ctrl+C, corrigir no CORE, voltar a correr |
| `ping` falha logo depois de iniciar a sessão | O OSPF ainda não convergiu | Esperar ~30 s |
| `git pull` recusado por causa de `__pycache__` | Ficheiros `.pyc` antigos | `git restore src/common/__pycache__/` e repetir |
