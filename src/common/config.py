# Interpretar chave = valor, comentarios # e opcoes nome=valor; preservar a ordem das chaves repetidas e validar por papel.
# Suportar todas as chaves das tabelas 4 e 5, sem valores por omissao nem IP/portas fixos no codigo (sec. 5.2).

def load_config(path, role):
    with open (path, "r", encoding = "utf-8") as file:
        for line in file:
            line = line.split('#', 1)[0].strip() # Remove comentarios e espacos em branco do inicio e fim da linha

            if not line:
                continue

            print (line)

