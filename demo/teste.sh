#!/bin/bash
# Lancar os testes no CORE a partir de um so terminal da VM.
#
# Nao faz parte do sistema nem do contrato: cada papel continua a arrancar pelo run.sh,
# exatamente como no banco de testes (./run.sh <papel> --id <id> --config <ficheiro>).
# O script so poupa a escrita: usa o vcmd do CORE para correr cada comando dentro do seu no,
# pela ordem certa, e no fim compara os registos com o tools/check_logs.py.
#
# Uso:   ./demo/teste.sh              lista os testes
#        ./demo/teste.sh <teste>      corre um teste (ex.: ./demo/teste.sh f3-1)
#        ./demo/teste.sh parar        termina processos que tenham ficado a correr
# Antes: arrancar a sessao do CORE com a topologia do projeto (botao verde).
# As perdas e atrasos da L1 configuram-se no CORE (duplo clique na ligacao): o script pede-o.

set -u

PROJ=$(cd "$(dirname "$0")/.." && pwd)          # raiz do projeto, venha de onde vier
SESSION=${CORE_SESSION:-$(ls -d /tmp/pycore.* 2>/dev/null | head -n 1)}
LOGS=/tmp/tp2                                     # registos (a chave log das configs)
CAPS=$LOGS/capturas                               # capturas de cada teste
OUT=/tmp/tp2-saida                                # o que cada processo escreve no terminal
JOBS=()

if [ -z "$SESSION" ] || [ ! -d "$SESSION" ]; then
    echo "Nao encontrei nenhuma sessao do CORE em /tmp/pycore.*: arranca a topologia primeiro."
    exit 1
fi

# --- Ajudas ---------------------------------------------------------------------------

# Corre um comando dentro de um no do CORE (no seu namespace de rede, como root)
no() {
    local node=$1; shift
    vcmd -c "$SESSION/$node" -- "$@"
}

titulo() {
    echo
    echo "=================================================================="
    echo " $1"
    echo "=================================================================="
}

# Pede uma configuracao no CORE e espera pelo Enter
confirma() {
    echo
    echo ">>> No CORE: $1"
    read -r -p ">>> Carrega Enter quando estiver pronto (Ctrl+C cancela) " _
    rede
    echo
}

# Mostra o que esta realmente configurado em cada ligacao entre routers (netem do CORE).
# A ligacao Ln usa a rede 10.0.1n.0/24; em cada ponta procura-se a interface com esse IP.
# O netem de uma interface atua sobre o que SAI por ela: "r1->r2" e o sentido de r1 para r2.
rede() {
    local n a b r o ifc cfg linha
    echo "  Rede lida do CORE:"
    for n in 1 2 3 4; do
        case $n in 1) a=r1; b=r2;; 2) a=r2; b=r3;; 3) a=r3; b=r4;; 4) a=r4; b=r1;; esac
        linha="    L$n:"
        for r in $a $b; do
            o=$([ "$r" = "$a" ] && echo "$b" || echo "$a")
            ifc=$(no "$r" ip -o -4 addr show 2>/dev/null | awk -v p="10.0.1$n." 'index($4, p) == 1 {print $2}')
            cfg=$(no "$r" tc qdisc show dev "$ifc" 2>/dev/null | grep -o 'delay [^ ]*\|loss [^ ]*' | tr '\n' ' ')
            linha="$linha  $r->$o: ${cfg:-sem perdas nem atraso}"
        done
        echo "$linha"
    done
}

# Cria as pastas e apaga os registos do teste anterior
prepara() {
    mkdir -p "$OUT" && rm -f "$OUT"/*
    no broker1 sh -c "mkdir -p $CAPS && rm -f $LOGS/*.log"
}

# Arranca um papel num no, em segundo plano, pelo run.sh.
# setsid -w poe-no no seu proprio grupo de processos (como o banco de testes faz),
# para o SIGSTOP/SIGCONT irem para o grupo inteiro; -w espera que ele termine.
arranca() {    # arranca <papel> <id> <config, relativa a configs/>
    local role=$1 id=$2 conf=$PROJ/configs/$3
    echo "  $(date +%T)  [$id] ./run.sh $role --id $id --config $conf"
    no "$id" setsid -w "$PROJ/run.sh" "$role" --id "$id" --config "$conf" > "$OUT/$id.out" 2>&1 &
    JOBS+=($!)
}

# Espera que cada subscritor tenha a sessao e as subscricoes confirmadas pelo broker,
# antes de arrancar os publicadores: com perdas, o proprio TCP do SubControl pode demorar
# varios segundos (SYN ou HELLO perdidos), e as publicacoes feitas antes da subscricao
# nao sao devidas a esse subscritor. Mede-se pelos bytes recebidos do broker na ligacao
# TCP: WELCOME (10 bytes) + um SUBACK (5 bytes) por cada chave subscribe da configuracao.
espera_subscricoes() {     # espera_subscricoes <id> <config> [<id> <config> ...]
    local id conf n alvo broker recebidos limite
    limite=$((SECONDS + 30))
    while [ $# -ge 2 ]; do
        id=$1; conf=$PROJ/configs/$2; shift 2
        n=$(tr -d '\r' < "$conf" | grep -c '^[[:space:]]*subscribe[[:space:]]*=')
        alvo=$((10 + 5 * n))
        broker=$(tr -d '\r' < "$conf" | grep '^[[:space:]]*broker_control' | cut -d= -f2 | cut -d'#' -f1 | tr -d ' ')
        while :; do
            recebidos=$(no "$id" ss -tniH state established dst "$broker" 2>/dev/null \
                        | grep -o 'bytes_received:[0-9]*' | head -n 1 | cut -d: -f2)
            if [ "${recebidos:-0}" -ge "$alvo" ]; then
                echo "  $(date +%T)  [$id] sessao e $n subscricao(oes) confirmadas pelo broker"
                break
            fi
            if [ $SECONDS -ge $limite ]; then
                echo "  $(date +%T)  [$id] AVISO: subscricao ainda nao confirmada; a continuar na mesma"
                break
            fi
            sleep 0.2
        done
    done
}

# Espera que todos os processos terminem sozinhos (duration / drain)
espera() {
    echo "  $(date +%T)  a espera que todos terminem sozinhos (duration/drain)..."
    wait "${JOBS[@]}"
    JOBS=()
    echo "  $(date +%T)  todos terminaram"
    for f in "$OUT"/*.out; do
        # (a linha do setsid so diz que o processo foi terminado por um sinal, pelo "parar")
        if grep -qv '^setsid: child .* did not exit normally' "$f" 2>/dev/null; then
            echo "  --- o que $(basename "$f" .out) escreveu no terminal:"
            grep -v '^setsid: child .* did not exit normally' "$f" | sed 's/^/      /'
        fi
    done
}

# Envia STOP ou CONT ao grupo de processos de um subscritor (dentro do seu no)
sinal() {      # sinal <id> <STOP|CONT>
    no "$1" sh -c '
        pid=$(pgrep -f "main[.]py subscriber --id $1 " | head -n 1)
        [ -n "$pid" ] || { echo "  $1 nao esta a correr"; exit 1; }
        pgid=$(ps -o pgid= -p "$pid" | tr -d " ")
        /bin/kill -$2 -- "-$pgid" && echo "  $(date +%T)  [$1] SIG$2 ao grupo de processos $pgid"
    ' sh "$1" "$2"
}

pausa() {      # pausa <id> <segundos>
    sinal "$1" STOP
    sleep "$2"
    sinal "$1" CONT
}

# Captura no broker1 (TCP e UDP, sem o OSPF)
captura_inicio() {     # captura_inicio <nome> [no, por omissao broker1]
    CAP=$CAPS/$1.pcap
    CAPNODE=${2:-broker1}
    no "$CAPNODE" tcpdump -i eth0 -w "$CAP" tcp or udp > "$OUT/tcpdump.txt" 2>&1 &
    CAPJOB=$!
    sleep 1
    echo "  $(date +%T)  [$CAPNODE] captura em $CAP"
}

captura_fim() {
    no "$CAPNODE" pkill -INT -f "tcpdump -i eth0 -w $CAP"
    wait "$CAPJOB" 2>/dev/null
    echo "  captura guardada: $CAP  (abrir no Wireshark: wireshark $CAP &)"
}

pub() { echo "--pub $LOGS/$1.log $PROJ/configs/$2"; }     # pub <id> <config>
sub() { echo "--sub $LOGS/$1.log $PROJ/configs/$2"; }     # sub <id> <config>

verifica() {
    echo
    echo "  Verificacao dos registos (tools/check_logs.py):"
    python3 "$PROJ/tools/check_logs.py" "$@"
}

# Maior intervalo entre duas entregas seguidas de cada subscritor
intervalos() {
    echo "  Intervalos entre entregas (um subscritor parado nao deve atrasar os outros):"
    for id in "$@"; do
        awk -v id="$id" 'NR > 1 && $1 - prev > max { max = $1 - prev } { prev = $1 }
            END { printf "    %s: %d entregas, maior intervalo %d ms\n", id, NR, max }' "$LOGS/$id.log"
    done
}

# Termina tudo o que tenha ficado a correr (Ctrl+C ou ./demo/teste.sh parar).
# Cada no do CORE tem os seus proprios processos (o pkill num no nao ve os dos outros),
# por isso o pkill corre em cada no de broker, publicador e subscritor da sessao.
parar() {
    local node
    for node in $(ls "$SESSION" | grep -E '^(broker|pub|sub)[0-9]+$'); do
        no "$node" pkill -CONT -f "main[.]py (broker|publisher|subscriber) --id" 2>/dev/null
        no "$node" pkill -TERM -f "main[.]py (broker|publisher|subscriber) --id" 2>/dev/null
        no "$node" pkill -INT -f "tcpdump -i eth0 -w $CAPS" 2>/dev/null
    done
}
trap 'echo; echo "Interrompido: a terminar os processos..."; parar; wait 2>/dev/null; exit 130' INT

# --- Testes ---------------------------------------------------------------------------

t_f1() {
    titulo "F1 - Primeira publicacao (fase 1): broker1, sub1, pub1"
    confirma "L1 sem perdas nem atraso (Loss = 0, Delay = 0)"
    prepara; captura_inicio f1
    arranca broker broker1 fase1/broker1.conf; sleep 1
    arranca subscriber sub1 fase1/sub1.conf
    espera_subscricoes sub1 fase1/sub1.conf
    arranca publisher pub1 fase1/pub1.conf
    espera; captura_fim
    verifica $(pub pub1 fase1/pub1.conf) $(sub sub1 fase1/sub1.conf)
}

t_f2_1() {
    titulo "F2-1 - Publicador e subscritor arrancam ANTES do broker"
    confirma "L1 sem perdas nem atraso (Loss = 0, Delay = 0)"
    prepara
    arranca publisher pub1 fase2/pub1.conf; sleep 1
    arranca subscriber sub1 fase2/sub1.conf; sleep 2
    arranca broker broker1 fase2/broker1.conf
    espera
    verifica $(pub pub1 fase2/pub1.conf) $(sub sub1 fase2/sub1.conf)
}

t_f2_2() {
    titulo "F2-2 - Perdas na rede (G1): 200 publicacoes com 20% de perdas"
    confirma "L1 com Loss = 20 (%) e Delay = 0"
    prepara; captura_inicio f2-2
    arranca broker broker1 fase2/broker1.conf; sleep 1
    arranca subscriber sub1 fase2/sub1.conf
    espera_subscricoes sub1 fase2/sub1.conf
    arranca publisher pub1 fase2/pub1.conf
    espera; captura_fim
    verifica $(pub pub1 fase2/pub1.conf) $(sub sub1 fase2/sub1.conf)
    echo; echo ">>> No fim: volta a por a L1 com Loss = 0"
}

t_f2_pausa() {   # t_f2_pausa <segundos>
    prepara
    arranca broker broker1 fase2/broker1.conf; sleep 1
    arranca subscriber sub1 fase2/sub1.conf
    espera_subscricoes sub1 fase2/sub1.conf
    arranca publisher pub1 fase2/pub1.conf
    sleep 6; pausa sub1 "$1"
    espera
    verifica $(pub pub1 fase2/pub1.conf) $(sub sub1 fase2/sub1.conf)
}

t_f2_3() {
    titulo "F2-3 - sub1 parado 3 s (abaixo de evict_after = 5 s): deve recuperar"
    confirma "L1 sem perdas nem atraso (Loss = 0, Delay = 0)"
    t_f2_pausa 3
}

t_f2_4() {
    titulo "F2-4 - sub1 parado 10 s (acima de evict_after = 5 s): deve ser expulso"
    confirma "L1 sem perdas nem atraso (Loss = 0, Delay = 0)"
    t_f2_pausa 10
    echo
    echo "  Esperado: o sub1 e expulso ~5 s depois de parar, por isso o check_logs mostra"
    echo "  publicacoes em falta no sub1 (as criadas depois da expulsao). E o resultado certo."
}

t_f2_5() {
    titulo "F2-5 - Janela deslizante: slow start visto na captura (200 pubs a 100/s)"
    confirma "L1 com Delay = 50000 (us) e Loss = 0"
    prepara; captura_inicio f2-5
    arranca broker broker1 fase2/broker1.conf; sleep 1
    arranca subscriber sub1 fase2/sub1.conf
    espera_subscricoes sub1 fase2/sub1.conf
    arranca publisher pub1 fase2/pub1-janela.conf
    espera; captura_fim
    verifica $(pub pub1 fase2/pub1-janela.conf) $(sub sub1 fase2/sub1.conf)
    echo
    echo "  Primeiros datagramas entre o pub1 e o broker1 (tempo, origem, destino, tamanho UDP):"
    echo "  os PUBLISH saem em grupos de 1, 2, 4, 8... separados por ~1 RTT (slow start)"
    tshark -r "$CAP" -Y udp -T fields -e frame.time_relative -e ip.src -e ip.dst -e udp.length \
        2>/dev/null | grep 10.0.1.10 | head -40
    echo; echo ">>> No fim: volta a por a L1 com Delay = 0"
}

t_f3_arranque() {
    arranca broker broker1 fase3/broker1.conf; sleep 1
    for i in 1 2 3 4; do arranca subscriber sub$i fase3/sub$i.conf; done
    espera_subscricoes sub1 fase3/sub1.conf sub2 fase3/sub2.conf sub3 fase3/sub3.conf sub4 fase3/sub4.conf
    for i in 1 2 3; do arranca publisher pub$i fase3/pub$i.conf; done
}

t_f3_verifica() {
    verifica $(pub pub1 fase3/pub1.conf) $(pub pub2 fase3/pub2.conf) $(pub pub3 fase3/pub3.conf) \
             $(sub sub1 fase3/sub1.conf) $(sub sub2 fase3/sub2.conf) \
             $(sub sub3 fase3/sub3.conf) $(sub sub4 fase3/sub4.conf)
}

t_f3_1() {
    titulo "F3-1 - Seletividade e filtros sobrepostos (3 publicadores, 4 subscritores)"
    confirma "L1 sem perdas nem atraso (Loss = 0, Delay = 0)"
    prepara; captura_inicio f3-1
    t_f3_arranque
    espera; captura_fim
    t_f3_verifica
    echo
    echo "  Na captura: PUBLISH enviados pelo broker1 a cada subscritor"
    echo "  (esperado sem perdas: sub1 .31 = 300, sub2 .32 = 400 (uma copia por publicacao,"
    echo "   apesar dos filtros sobrepostos), sub3 .33 = 100, sub4 .34 = 100)"
    tshark -r "$CAP" -Y "ip.src == 10.0.3.20 && udp.length > 18" -T fields -e ip.dst 2>/dev/null \
        | sort | uniq -c | sed 's/^/    /'
    local n
    n=$(tshark -r "$CAP" -Y 'ip.src == 10.0.3.20 && frame contains "south/station2"' 2>/dev/null | wc -l)
    echo "  Datagramas do broker1 com south/station2/humidity (ninguem o pediu): $n (esperado 0)"
}

t_f3_2() {
    titulo "F3-2 - G1 e G2 com perdas na L1: completo; G2 sem duplicados, G1 com repeticoes"
    confirma "L1 com perdas (Loss = 20 no guiao; podes experimentar outros valores) e Delay = 0"
    prepara; captura_inicio f3-2
    t_f3_arranque
    espera; captura_fim
    t_f3_verifica
    echo; echo ">>> No fim: volta a por a L1 com Loss = 0"
}

t_f3_3() {   # segundos de pausa opcionais (por omissao 3)
    local secs=${1:-3}
    titulo "F3-3 - sub3 parado $secs s: os outros subscritores continuam a receber"
    confirma "L1 sem perdas nem atraso (Loss = 0, Delay = 0)"
    prepara
    t_f3_arranque
    sleep 6; pausa sub3 "$secs"
    espera
    t_f3_verifica
    echo
    intervalos sub1 sub2 sub4 sub3
    if [ "$secs" -ge 5 ]; then
        echo "  (pausa >= evict_after = 5 s: o sub3 e expulso, por isso tem publicacoes em falta)"
    fi
}

t_f4_sessoes() {
    titulo "F4-0 - Sessoes entre brokers vizinhos (broker2 arranca 2 s depois)"
    confirma "L1 a L4 sem perdas nem atraso"
    prepara
    arranca broker broker1 fase4/broker1.conf
    arranca broker broker3 fase4/broker3.conf
    sleep 2
    arranca broker broker2 fase4/broker2.conf
    sleep 4
    echo "  $(date +%T)  a terminar os brokers (este teste so verifica as sessoes)"
    parar
    espera
    echo
    echo "  Esperado: broker1 -> broker2 (ligamos nos) e broker2 -> broker3 (ligamos nos),"
    echo "  e do outro lado de cada uma 'ligou-se a nos'; nenhuma sessao broker1 - broker3."
}

t_f4_arranque() {
    arranca broker broker1 fase4/broker1.conf
    arranca broker broker2 fase4/broker2.conf
    arranca broker broker3 fase4/broker3.conf
    sleep 2   # tempo para as sessoes entre vizinhos
    for i in 1 2 3 4; do arranca subscriber sub$i fase4/sub$i.conf; done
    espera_subscricoes sub1 fase4/sub1.conf sub2 fase4/sub2.conf sub3 fase4/sub3.conf sub4 fase4/sub4.conf
    sleep 1   # tempo para as subscricoes se propagarem entre brokers
    for i in 1 2 3; do arranca publisher pub$i fase4/pub$i.conf; done
}

t_f4_verifica() {
    verifica $(pub pub1 fase4/pub1.conf) $(pub pub2 fase4/pub2.conf) $(pub pub3 fase4/pub3.conf) \
             $(sub sub1 fase4/sub1.conf) $(sub sub2 fase4/sub2.conf) \
             $(sub sub3 fase4/sub3.conf) $(sub sub4 fase4/sub4.conf)
    echo
    echo "  sub4 (subscreve aos 10 s e cancela aos 20 s): recebeu de north/station8/temperature"
    echo "    $(grep -c 'north/station8' "$LOGS/sub4.log") entregas, message_id de $(grep 'north/station8' "$LOGS/sub4.log" | awk '{print $4}' | sort -n | head -n 1) a $(grep 'north/station8' "$LOGS/sub4.log" | awk '{print $4}' | sort -n | tail -n 1)"
    echo
    echo "  Trafego em cada ligacao entre brokers (captura no broker2, tools/ligacoes.py):"
    python3 "$PROJ/tools/ligacoes.py" "$CAP"
}

t_f4_1() {
    titulo "F4-1 - Tres brokers: entrega a dois saltos, subscricao a meio e cancelamento"
    confirma "todas as ligacoes sem perdas nem atraso"
    prepara; captura_inicio f4-1 broker2
    t_f4_arranque
    espera; captura_fim
    t_f4_verifica
    echo
    echo "  Esperado: RESULTADO OK; south/station2/humidity em nenhuma ligacao entre brokers;"
    echo "  north/station8/temperature entre brokers so enquanto o sub4 a subscreveu."
}

t_f4_2() {
    titulo "F4-2 - Tres brokers com perdas nas ligacoes entre brokers"
    confirma "L2 e L3 com Loss = 20 (%) (sao as ligacoes broker1-broker2 e broker2-broker3)"
    prepara; captura_inicio f4-2 broker2
    t_f4_arranque
    espera; captura_fim
    t_f4_verifica
    echo; echo ">>> No fim: volta a por L2 e L3 com Loss = 0"
}

lista() {
    cat <<'LISTA'
Uso: ./demo/teste.sh <teste>

  f1      fase 1: primeira publicacao (broker1, sub1, pub1)
  f2-1    publicador e subscritor arrancam antes do broker
  f2-2    200 publicacoes com 20% de perdas na L1 (G1)
  f2-3    sub1 parado 3 s: recupera
  f2-4    sub1 parado 10 s: expulso
  f2-5    janela deslizante: slow start na captura (Delay de 50 ms na L1)
  f3-1    seletividade e filtros sobrepostos, com contagem na captura
  f3-2    G1 e G2 com 20% de perdas
  f3-3 [s] sub3 parado s segundos (3 por omissao); os outros nao sao afetados
  f4-0    sessoes entre os tres brokers vizinhos
  f4-1    tres brokers: dois saltos, subscricao a meio, cancelamento, trafego por ligacao
  f4-2    o mesmo com 20% de perdas em L2 e L3 (entre brokers)
  parar   termina processos que tenham ficado a correr

Registos em /tmp/tp2, capturas em /tmp/tp2/capturas.
LISTA
}

case "${1:-}" in
    f1)    t_f1 ;;
    f2-1)  t_f2_1 ;;
    f2-2)  t_f2_2 ;;
    f2-3)  t_f2_3 ;;
    f2-4)  t_f2_4 ;;
    f2-5)  t_f2_5 ;;
    f3-1)  t_f3_1 ;;
    f3-2)  t_f3_2 ;;
    f3-3)  t_f3_3 "${2:-3}" ;;
    f4-0)  t_f4_sessoes ;;
    f4-1)  t_f4_1 ;;
    f4-2)  t_f4_2 ;;
    parar) parar; echo "Processos terminados." ;;
    *)     lista ;;
esac
