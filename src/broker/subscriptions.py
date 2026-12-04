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
        # quem subscreveu -> {filtro: qos}. Quem subscreveu e o Client da ligacao: um
        # subscritor local ou um broker vizinho (que subscreve em nome dos que estao do lado dele)
        self.filters = {}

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



    def merged_filters(self, exclude=None):
        """{filtro: maior qos} de todas as subscricoes, exceto as de exclude.
        E o que um broker anuncia a um vizinho: tudo o que lhe interessa, menos o que
        veio desse mesmo vizinho (split horizon).
        """
        merged = {}
        for owner, owner_filters in self.filters.items():
            if owner is exclude:
                continue
            for topic_filter, qos in owner_filters.items():
                merged[topic_filter] = max(qos, merged.get(topic_filter, 0))
        return merged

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