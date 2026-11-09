# Interpretar chave = valor, comentarios # e opcoes nome=valor; preservar a ordem das chaves repetidas e validar por papel.
# Suportar todas as chaves das tabelas 4 e 5, sem valores por omissao nem IP/portas fixos no codigo (sec. 5.2).

## pub1.conf (texto)                               config (dicionário)
## broker_control = 10.0.3.20:7310   ──────►  {"broker_control": ("10.0.3.20", 7310),
## start_after    = 2                          "start_after": 2.0,
## publish = north/... qos=1 count=1 rate=1    "publish": [{"topic": "north/...", "qos": 1, ...}]}

def load_config(path, role):
    config = {}
    repeatable_keys = {"publish", "subscribe", "at", "peer"}


    with open (path, "r", encoding = "utf-8") as file:
        for line in file:
            line = line.split('#', 1)[0].strip() # Remove comentarios e espacos em branco do inicio e fim da linha

            #se a linha ficou vazia(era um comentario ou linha em branco), passa a seguinte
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

    for key in time_keys: # Verifica se as chaves que devem ser tempos estão presentes e converte
        if key in config:
            config[key] = float(config[key])

    # exemplo: "10.0.3.20:7310" passa a ("10.0.3.20", 7310)
    if "broker_control" in config: # Verifica se a chave broker_control está presente e converte para inteiro
        ip, port = config["broker_control"].split(':')
        config["broker_control"] = (ip, int(port))

    if "peer" in config: # Converte os valores de peer para tuplas (ip, port)
        peers = []

        for value in config["peer"]:
            ip, port = value.split(':')
            peers.append((ip, int(port)))
        config["peer"] = peers


    if "publish" in config: # Verifica se a chave publish está presente e processa as publicações
        publications = []

        for value in config["publish"]:
            parts = value.split()
            topic = parts[0]

            options = {}
            for option in parts[1:]:
                name, option_value = option.split('=', 1) #  1 means split only at the first '='
                options[name] = option_value

            publication = {
                "topic": topic,
                "qos": int(options["qos"]),
                "count": int(options["count"]),
                "rate": float(options["rate"])
            }
            publications.append(publication)

        config["publish"] = publications

    if "subscribe" in config: # Verifica se a chave subscribe está presente e processa as assinaturas
        subscriptions = []

        for value in config["subscribe"]:
            parts = value.split()
            topic_filter = parts[0]

            options = {}
            for option in parts[1:]:
                name, option_value = option.split('=', 1)
                options[name] = option_value

            subscription = {
                "filter": topic_filter,
                "qos": int(options["qos"])
            }
            subscriptions.append(subscription)

        config["subscribe"] = subscriptions


    if "at" in config:
        actions = []

        for value in config["at"]:
            parts = value.split()
            seconds = float(parts[0])

            options = {}
            for option in parts[1:]:
                name, option_value = option.split('=', 1)
                options[name] = option_value

            if "subscribe" in options:
                action = {
                    "time": seconds,
                    "action": "subscribe",
                    "filter": options["subscribe"],
                    "qos": int(options["qos"])
                }

            elif "unsubscribe" in options:
                action = {
                    "time": seconds,
                    "action": "unsubscribe",
                    "filter": options["unsubscribe"]
                }
            else:
                raise ValueError(f"Ação at inválida: {value}")
            
            actions.append(action)
        config["at"] = actions


    return config
