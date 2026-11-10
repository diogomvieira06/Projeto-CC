# Interpretar broker/publisher/subscriber, --id e --config; carregar a configuracao e iniciar o papel escolhido sem ler do teclado.
# Coordenar o ciclo de vida e a terminacao automatica, sem criar processos desligados do grupo original (sec. 5.2).

##  ./run.sh broker --id broker1 --config /tmp/tp2/broker1.conf
##          │
##          ▼
##  main.py ── 1. lê os argumentos ──► role="broker", id="broker1", config="/tmp/.../broker1.conf"
##          ── 2. lê o ficheiro ─────► config = {"bind": "10.0.3.20", "control_port": 7310, ...}
##          ── 3. arranca o papel ───► Broker("broker1", config).run()

import argparse
import sys

from common.config import load_config

ROLES = ("broker", "publisher", "subscriber")

#le os argumentos da linha de comandos
#1º argumento so aceita broker, publisher ou subscriber
#--id -> obrigatorio
#--config -> obrigatorio
#se tiver tudo certo, devolve um objeto com os valores dos argumentos
def parse_args(argv):
    parser = argparse.ArgumentParser(prog = "run.sh")
    parser.add_argument("role", choices=ROLES)
    parser.add_argument("--id", required=True) # e usado para o broker se identificar 
    parser.add_argument("--config", required=True)
    return parser.parse_args(argv)


def main(argv):
    args = parse_args(argv)
    # carrega o ficheiro de configuracao e devolve o dicionario com as chaves e valores
    config = load_config(args.config, args.role)

    #consoante o papel, importa a classe certa e da lhe o nome Role
    if args.role == "broker":
        from broker.broker import Broker as Role
    elif args.role == "publisher":
        from publisher.publisher import Publisher as Role
    else:
        from subscriber.subscriber import Subscriber as Role

    Role(args.id, config).run()
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))