#validar o formato dos topicos (regiao/estacao/metrica) e dos filtros de subscricao
#filtros completos (um topico) ou prefixos de 1 ou 2 niveis terminados em /* 

#um topico tem sempre 3 niveis
TOPIC_LEVELS = 3

#um nivel valido nao é vazio, nao tem * e nao tem espacos
def valid_level(level):
    return level != "" and "*" not in level and not any (c.isspace() for c in level)

#um topico valido tem exatamente 3 niveis validos
def valid_topic(topic):
    levels = topic.split("/")
    return len(levels) == TOPIC_LEVELS and all(valid_level(level) for level in levels)

#um filtro é valido se for um topico completo
#ou 1 prefixo de 1 ou 2 niveis validos terminados em /*
def valid_filter(topic_filter):
    if topic_filter.endswith("/*"):
        levels = topic_filter[:-2].split("/") # tira o /* (2 caracteres) do fim
        return len(levels) < TOPIC_LEVELS and all(valid_level(level) for level in levels)
    
    return valid_topic(topic_filter)