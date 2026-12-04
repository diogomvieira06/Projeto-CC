#!/usr/bin/env python3
"""Conta, numa captura, o trafego em cada ligacao entre brokers vizinhos (fase 4).

Uso: python3 tools/ligacoes.py captura.pcap

Para cada sentido de cada par de brokers mostra: quantos pacotes IP passaram, quantos
PUBLISH e ACK do EventCast (e os PUBLISH por topico), e quantas mensagens SubControl de
cada tipo. Serve para comparar o custo do plano de dados e do plano de controlo em cada
ligacao, incluindo os topicos que ninguem pediu.
Le os campos com o tshark; os cabecalhos sao interpretados aqui (o tshark nao conhece
os nossos protocolos).
"""

import subprocess
import sys
from collections import Counter, defaultdict

BROKERS = {"10.0.3.20": "broker1", "10.0.4.20": "broker2", "10.0.5.20": "broker3"}
SUBCONTROL = {1: "HELLO", 2: "WELCOME", 3: "SUBSCRIBE", 4: "SUBACK",
              5: "UNSUBSCRIBE", 6: "UNSUBACK", 7: "BYE"}


def read_fields(pcap, display_filter="tcp or udp"):
    command = ["tshark", "-r", pcap, "-Y", display_filter, "-T", "fields", "-E", "separator=;",
               "-e", "ip.src", "-e", "ip.dst", "-e", "tcp.payload", "-e", "data.data"]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        sys.exit(f"tshark falhou: {result.stderr.strip()}")
    for line in result.stdout.splitlines():
        parts = line.split(";")
        if len(parts) == 4:
            yield parts


def to_bytes(text):
    return bytes.fromhex(text.replace(":", "")) if text else b""


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)

    packets = Counter()
    eventcast = defaultdict(Counter)
    topics = defaultdict(Counter)
    distinct = defaultdict(set)   # (ligacao, topico) -> message_id vistos (publicacoes distintas)
    control = defaultdict(Counter)
    tcp_retransmissions = Counter()

    for src, dst, tcp_payload, udp_payload in read_fields(sys.argv[1]):
        if src not in BROKERS or dst not in BROKERS:
            continue  # so interessa o trafego entre brokers
        link = (BROKERS[src], BROKERS[dst])
        packets[link] += 1

        data = to_bytes(udp_payload)
        if len(data) >= 2 and data[1] == 1 and len(data) >= 18:      # PUBLISH
            eventcast[link]["PUBLISH"] += 1
            topic = data[18:18 + data[3]].decode("utf-8", "replace")
            topics[link][topic] += 1
            distinct[(link, topic)].add(data[12:16])                  # message_id
        elif len(data) >= 2 and data[1] == 2:                         # ACK
            eventcast[link]["ACK"] += 1

    # Mensagens SubControl: contam-se so os segmentos TCP originais. Com perdas, o TCP
    # retransmite segmentos, e contar os dados outra vez diria que houve mais mensagens.
    # As retransmissoes TCP contam-se a parte (sao custo real na ligacao).
    for src, dst, tcp_payload, _ in read_fields(sys.argv[1], "tcp.len > 0 and not tcp.analysis.retransmission and not tcp.analysis.fast_retransmission"):
        if src not in BROKERS or dst not in BROKERS:
            continue
        link = (BROKERS[src], BROKERS[dst])
        data = to_bytes(tcp_payload)
        while len(data) >= 4:                                         # frames SubControl
            length = int.from_bytes(data[2:4], "big")
            control[link][SUBCONTROL.get(data[1], f"tipo {data[1]}")] += 1
            data = data[4 + length:]

    for src, dst, _, _ in read_fields(sys.argv[1], "tcp.analysis.retransmission or tcp.analysis.fast_retransmission"):
        if src in BROKERS and dst in BROKERS:
            tcp_retransmissions[(BROKERS[src], BROKERS[dst])] += 1

    if not packets:
        print("  Nenhum pacote entre brokers nesta captura.")
        return

    for link in sorted(packets):
        print(f"  {link[0]} -> {link[1]}: {packets[link]} pacotes IP")
        print(f"      EventCast: {eventcast[link]['PUBLISH']} PUBLISH, {eventcast[link]['ACK']} ACK")
        for topic, count in sorted(topics[link].items()):
            print(f"          {count:5d}  {topic}  ({len(distinct[(link, topic)])} publicacoes distintas)")
        if control[link]:
            text = ", ".join(f"{name} {count}" for name, count in sorted(control[link].items()))
            print(f"      SubControl: {text}")
        if tcp_retransmissions[link]:
            print(f"      (mais {tcp_retransmissions[link]} segmentos TCP retransmitidos)")


if __name__ == "__main__":
    main()
