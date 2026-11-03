# Interpretar chave = valor, comentarios # e opcoes nome=valor; preservar a ordem das chaves repetidas e validar por papel.
# Suportar todas as chaves das tabelas 4 e 5, sem valores por omissao nem IP/portas fixos no codigo (sec. 5.2).

def load_config(path, role):
    config = {}
    repeatable_keys = {"publish", "subscribe", "at", "peer"}


    with open (path, "r", encoding = "utf-8") as file:
        for line in file:
            line = line.split('#', 1)[0].strip() # Remove comentarios e espacos em branco do inicio e fim da linha

            if not line:
                continue

            if "=" not in line:
                raise ValueError(f"Linha de configuração inválida: {line}")

            key, value = line.split('=', 1) # atribui a chave e valor separados pelo '='
            key = key.strip() 
            value = value.strip()

            if not key or not value: # Verifica se a chave ou valor estão vazios
                raise ValueError(f"Chave ou valor inválido na linha: {line}")

            if key in repeatable_keys: # Chaves que podem se repetir, armazenar em lista
                if key not in config:
                    config[key] = []
                config[key].append(value)
            else:                      # Chaves que não podem se repetir, armazenar valor único
                if key in config:
                    raise ValueError(f"Chave repetida não permitida: {key}")

                config[key] = value

    integer_keys = {"control_port", "data_port"}
    time_keys = {"duration", "start_after", "drain", "evict_after"}

    for key in integer_keys: # Verifica se as chaves que devem ser inteiros estão presentes e converte
        if key in config:
            config[key] = int(config[key])

    for key in time_keys: 
        if key in config:
            config[key] = float(config[key])


    if "broker_control" in config: # Verifica se a chave broker_control está presente e converte para inteiro
        ip, port = config["broker_control"].split(':')
        config["broker_control"] = (ip, int(port))

    if "peer" in config:
        peers = []

        for value in config["peer"]:
            ip, port = value.split(':')
            peers.append((ip, int(port)))
        config["peer"] = peers


    return config
