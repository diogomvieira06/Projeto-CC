# Guardar filtros por subscritor, corresponder topicos regiao/estacao/metrica e prefixos terminados em /* e permitir cancelamentos.
# Unificar filtros sobrepostos por destinatario; usar o maior qos correspondente limitado pelo qos do fluxo, ou documentar a simplificacao aceite (secs. 3.4 e 4).

#é a lista de interesses do broker. guarda um dicionario de dicionarios

#diz se um topico corresponde a um filtro
def matches(topic, topic_filter):
    if topic_filter.endswith("/*"):
        return topic.startswith(topic_filter[:-1])
    return topic == topic_filter


class SubscriptionTable:

    def __init__(self):
        self.filters = {} # session_id -> {filtro: qos}

    #guarda um filtro, se ja existia atualiza o qos
    def add(self, session_id, topic_filter, qos):
        self.filters.setdefault(session_id, {}) [topic_filter] = qos

    #retira um filtro, devolve False se o subscritor nao o tinha
    def remove(self, session_id, topic_filter):
        session_filters = self.filters.get(session_id, {})
        if topic_filter not in session_filters:
            return False
        del session_filters[topic_filter] #del -> delete
        return True

    #retira todos os filtros de um subscritor quando a sessa termina
    def remove_all(self, session_id):
        self.filters.pop(session_id, None)



    def interested(self, topic, stream_qos):
        """Devolve {session_id: qos da entrega} dos subscritores interessados no topico.

        Cada subscritor aparece uma so vez, mesmo com varios filtros correspondentes
        (filtros sobrepostos entregam uma copia). O qos da entrega e o maior dos
        filtros correspondentes, limitado pelo qos do fluxo do publicador.
        """

        result = {}
        for session_id, session_filters in self.filters.items():
            matching = [qos for topic_filter, qos in session_filters.items() if matches(topic, topic_filter)]

            if matching:
                result[session_id] = min(max(matching), stream_qos)

        return result