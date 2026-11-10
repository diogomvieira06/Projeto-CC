#compara os registos dos publicadores com os dos subscritores, e verifica se existem registos que não foram recebidos pelos subscritores
# Uso: python3 tools/check_logs.py --pub pub1.log pub1.conf --sub sub1.log sub1.conf [--sub ...]

import argparse
import sys
from collections import Counter
from pathlib import Path


# Permite importar o config.py do projeto, a partir de qualquer pasta
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from common.config import load_config  


#le os ficheiros linha a linha
#de cada linha valida, guarda so o par (topico, message_id) pq isso e q identifica uma publicacao
def read_log(path):
    entries = []
    errors = []
    with open(path, encoding="utf-8") as file:
        for number, line in enumerate(file, start=1):
            fields = line.split()# separa a linha pelos espaços
            if len(fields) != 4 or not fields[0].isdigit():
                errors.append(f"linha {number}: {line.strip()!r}")
                continue
            _timestamp, _process_id, topic, message_id = fields
            entries.append((topic, message_id))
    return entries, errors

#se o flitro terminar em /* retira se o * e ve se se o topico comeca por isso
def matches(topic, topic_filter):
    if topic_filter.endswith("/*"):
        return topic.startswith(topic_filter[:-1])# ex: "north/*" passa a "north/"
    return topic == topic_filter



"""Aplica a regra do enunciado:

Junta o qos de todos os filtros do subscritor que correspondem ao tópico.
Se nenhum corresponde, devolve None: o subscritor não pediu o tópico.
Com filtros sobrepostos, fica o maior (max), e depois limita-o pelo qos do fluxo do publicador (min), porque a subscrição não pode elevar a garantia.
"""
def delivery_qos(topic, subscritions, stream_qos):
    matching = [sub["qos"] for sub in subscritions if matches (topic, sub["filter"])]
    if not matching:
        return None # o subscritor nao pediu este topico
    return min(max(matching), stream_qos)

#mostra ate 10 exemplos de cada problema
#por exemplo, com 25 publicacoes em falta, mostra 10 e diz que existem mais 15 que nao foram mostradas
def show(label, items, limit=10):
    if items:
        text = ", ".join(" ".join(item) if isinstance(item, tuple) else item for item in items[:limit])
        more = f" (e mais {len(items) - limit})" if len(items) > limit else ""
        print(f"    {label}: {text}{more}")



#le o .conf do subscritor e o seu log
#conta quantas vezes cada publicacao aparece no log
#para cada publicacao do publicador calcula o qos da entrega e quantas vezes foi registada
def check_subscriber(log_path, conf_path, published, topic_qos):
    config = load_config(conf_path, "subscriber")
    entries, errors = read_log(log_path)
    counts = Counter(entries)

    changing = [action["filter"] for action in config["at"]]

    missing, repeated_g1, repeated_g2, not_requested = [], [], [], []


    for publication in published:
        topic = publication[0]
        qos = delivery_qos(topic, config["subscribe"], topic_qos.get(topic, 1))
        times = counts[publication]
        uncertain = any(matches(topic, f) for f in changing)

        if times > 1:
            (repeated_g2 if qos == 2 else repeated_g1).append(publication)
        if uncertain:
            continue
        if qos is None and times > 0:
            not_requested.append(publication)
        elif qos is not None and times == 0:
            missing.append(publication)

    published_set = set(published)  # procurar num conjunto e muito mais rapido do que numa lista
    unknown = [entry for entry in counts if entry not in published_set]

    print(f"{Path(log_path).name}: {len(entries)} linhas, em falta {len(missing)}, "
          f"repetidas {len(repeated_g1)} em G1 (aceitavel) e {len(repeated_g2)} em G2, "
          f"nao pedidas {len(not_requested)}, desconhecidas {len(unknown)}")
    show("linhas invalidas", errors)
    show("em falta", missing)
    show("repetidas em G2", repeated_g2)
    show("nao pedidas", not_requested)
    show("desconhecidas", unknown)

    return len(errors) + len(missing) + len(repeated_g2) + len(not_requested) + len(unknown)



def main():
    parser = argparse.ArgumentParser(description="Compara registos de publicadores e subscritores.")
    parser.add_argument("--pub", nargs=2, action="append", required=True, metavar=("LOG", "CONF"))
    parser.add_argument("--sub", nargs=2, action="append", required=True, metavar=("LOG", "CONF"))
    args = parser.parse_args()

    # 1. O que foi publicado, e com que qos cada topico foi publicado
    published = []
    topic_qos = {}
    problems = 0
    for log_path, conf_path in args.pub:
        for stream in load_config(conf_path, "publisher")["publish"]:
            topic_qos[stream["topic"]] = stream["qos"]
        entries, errors = read_log(log_path)
        print("\n\n==============================================================================================================")
        print(f"{Path(log_path).name}: {len(entries)} publicacoes")
        show("linhas invalidas", errors)
        problems += len(errors)
        published.extend(entries)

    repeated = [entry for entry, times in Counter(published).items() if times > 1]
    show("publicadas mais do que uma vez", repeated)
    problems += len(repeated)
    published = list(dict.fromkeys(published))  # sem repeticoes, pela ordem original

    # 2. Cada subscritor
    for log_path, conf_path in args.sub:
        problems += check_subscriber(log_path, conf_path, published, topic_qos)

    print("\nRESULTADO:", "OK\n" if problems == 0 else f"FALHOU ({problems} problemas)")
    print("\n==============================================================================================================")

    return 0 if problems == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
