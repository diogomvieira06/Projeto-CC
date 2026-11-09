#!/bin/sh 

# Implementar o arranque de broker, publisher e subscriber com --id e --config, resolvendo caminhos a partir deste script.
# Usar LF, permissao de execucao e manter os processos no grupo original; nao depender da diretoria atual nem de instalacoes pela rede.

# porta de entrada do sistema, recebe o comando e arranca o programa Python correspondente, passando os argumentos --id e --config


here=$(cd "$(dirname "$0")" && pwd)
exec python3 "$here/src/main.py" "$@"