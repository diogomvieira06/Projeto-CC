# Escrever registos de publicadores e subscritores: <timestamp_ms> <id> <topico> <message_id>, com tempo Unix em milissegundos e flush por linha.
# Preservar o mesmo message_id nos dois extremos; registar cada publicacao original no publicador e cada entrega efetiva no subscritor.
