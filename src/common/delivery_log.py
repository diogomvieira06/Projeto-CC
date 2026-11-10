# Escrever registos de publicadores e subscritores: <timestamp_ms> <id> <topico> <message_id>, com tempo Unix em milissegundos e flush por linha.
# Preservar o mesmo message_id nos dois extremos; registar cada publicacao original no publicador e cada entrega efetiva no subscritor.
import time

def write_log(file, process_id, topic, message_id):
    timestamp_ms = time.time_ns() // 1_000_000 

    line = f"{timestamp_ms} {process_id} {topic} {message_id}\n"

    file.write(line) # Escrever a linha no ficheiro
    file.flush() # Garantir que cada linha é escrita imediatamente no ficheiro