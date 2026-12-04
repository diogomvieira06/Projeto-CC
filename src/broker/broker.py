# Gerir sessoes TCP, sockets UDP e entregas aos interessados, com filas e confirmacoes independentes por destinatario.
# Aplicar duration e evict_after: fechar a sessao e descartar pendencias do subscritor inativo no prazo exigido; nao escrever registo de entregas do broker.

import selectors
import socket
import time
import sys

from broker.subscriptions import SubscriptionTable
from common.reliability import SendWindow
from protocols import eventcast, subcontrol
from common.topics import valid_filter, valid_topic
from collections import deque


#cada vez que um cliente se liga, o broker cria um Client cim tudo o q precisa sobre ele

class Client:
    def __init__(self, sock, adress):
        self.sock = sock # socket TCP so deste cliente
        self.adress = adress #(ip, porta TCP) do cliente
        self.reader = subcontrol.FrameReader() #separa as mensagens desta stream TCP
        self.session_id = None #atribuido no WELCOME
        self.role = None #ROLE_PUBLISHER ou ROLE_SUBSCRIBER
        self.client_id = None
        self.data_adress = None # (ip, porta UDP)
        #janela deslizante das entrefas a este cliente (so usada nos subscritores):
        #cada subscritor tem a sua, por isso um que deixe de confirmar so enche a sua
        self.window = SendWindow()
        # Instante desde o qual existem entregas sem confirmacao
        self.unconfirmed_since = None
        
        #so nas ligacoes a brokers vizinhos(fase 4):
        self.peer = None# (ip, porta TCP) do vizinho, tal como vem na chave peer
        self.outgoing = False# True se fomos nos a iniciar a ligacao (somos o "cliente")
        self.connecting = False# True enquanto o connect() nao tiver terminado
        
        self.announced = {}       # filtros que ja anunciamos a este vizinho: {filtro: qos}

        # seqs das ultimas publicacoes recebidas deste emissor (publicador ou vizinho), para
        # reconhecer retransmissoes: um PUBLISH com um seq ja visto e a mesma transmissao
        # repetida (o nosso ACK perdeu-se). Confirma-se outra vez, mas nao se reencaminha.
        self.seen_seqs = set()
        self.seen_order = deque()

    def first_time(self, seq):
        """True se este seq ainda nao tinha chegado deste emissor (e passa a ficar registado)."""
        if seq in self.seen_seqs:
            return False
        self.seen_seqs.add(seq)
        self.seen_order.append(seq)
        if len(self.seen_order) > 4096:  # guarda so os mais recentes (bem mais do que a janela)
            self.seen_seqs.discard(self.seen_order.popleft())
        return True


class Broker:
    #le a configuracao e cria o estado global
    def __init__(self, broker_id, config):
        # Inicializa o broker
        self.broker_id = broker_id
        self.bind = config["bind"]
        self.control_port = (config["control_port"])
        self.data_port = (config["data_port"])
        self.duration = (config["duration"])
        self.evict_after = (config["evict_after"])

        self.tcp_socket = None
        self.udp_socket = None
        self.selector = selectors.DefaultSelector() # vigia varios sockets ao mesmo tempo

        self.clients = set() # todas as ligacoes TCP abertas
        self.sessions = {}
        self.next_session_id = 1
        self.subscriptions = SubscriptionTable()
        
        #fase 4: brokers vizinhos, tal como vem nas chaves peer (lista de (ip, porta TCP))
        self.peer_addresses = config.get("peer", [])
        self.peers = {}# (ip, porta) do vizinho -> Client da ligacao com ele
        self.peer_retry_at = {}# (ip, porta) do vizinho -> quando voltar a tentar ligar
        
        self.stopping = False# True no fim: deixa de anunciar alteracoes aos vizinhos

    
    def start(self):
        # Socket TCP para o protocolo SubControl
        self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_socket.bind((self.bind, self.control_port))
        self.tcp_socket.listen()

        # Socket UDP para o protocolo EventCast
        self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_socket.bind((self.bind, self.data_port))

        # serve para vigiar os dois sockets ao mesmo tempo
        self.selector.register(self.tcp_socket, selectors.EVENT_READ, data="listen")
        self.selector.register(self.udp_socket, selectors.EVENT_READ, data="udp")



    def run(self):
        self.start()
        end_time = time.monotonic() + self.duration

        try:
            while time.monotonic() < end_time:
                remaining = end_time - time.monotonic()

                # Tempo maximo de espera ate terminar o Broker
                timeout = max(0, remaining)

                # Acordar quando expirar o proximo temporizador de alguma janela
                #pergunta-se a cada janela quando expira o seu próximo temporizador (next_deadline), e fica-se com o mais próximo. 
                #As janelas sem nada pendente devolvem None, e são ignoradas.
                deadlines = [client.window.next_deadline() for client in self.receivers()]
                
                deadlines = [d for d in deadlines if d is not None]

                if deadlines:
                    timeout = min(
                        timeout,
                        max(0, min(deadlines) - time.monotonic())
                    )

                # Verificar quando termina o prazo de evict_after
                next_evict = min(
                    (
                        client.unconfirmed_since + self.evict_after
                        for client in self.clients
                        if client.role == subcontrol.ROLE_SUBSCRIBER
                        and client.unconfirmed_since is not None
                    ),
                    default=None
                )

                # Acordar tambem quando chegar o prazo de expulsao
                if next_evict is not None:
                    timeout = min(
                        timeout,
                        max(0, next_evict - time.monotonic())
                    )
                    
                #ligar aos vizinhos que nos cabe iniciar e q ainda nao estao ligados
                #enquanto faltar algum, acordar pelo menos a cada 0,5s para tentar outra vez
                if self.connect_peers():
                    timeout = min(timeout, 0.5)

                # Esperar por eventos TCP ou UDP
                events = self.selector.select(timeout=timeout)

                # Processar os eventos recebidos
                for key, _mask in events:
                    if key.data == "listen":
                        self.accept_client()
                    elif key.data == "udp":
                        self.handle_datagram()
                    elif key.data.connecting:
                        self.finish_connect(key.data)# o connect() a um vizinho terminou
                    else:
                        self.handle_client(key.data)  # key.data e o Client desse socket

                # Expulsar Subscribers que ultrapassaram evict_after
                self.evict_inactive()

                # Verificar se existem publicacoes para retransmitir
                self.retransmit_pending()

        finally:
            self.stopping = True
            
            for client in list(self.clients):
                self.close_client(client)

            self.selector.close()
            self.tcp_socket.close()
            self.udp_socket.close()


    # Quando dois brokers se tem um ao outro como peer, so um deles inicia a ligacao:
    # o que tiver o endereco de controlo (IP, porta) menor. Assim nunca ficam duas sessoes
    # entre o mesmo par. Na linha broker1 - broker2 - broker3, o broker1 liga ao broker2
    # e o broker2 liga ao broker3.
    def initiates(self, peer):
        mine = (socket.inet_aton(self.bind), self.control_port)
        theirs = (socket.inet_aton(peer[0]), peer[1])
        
        return mine < theirs


    # Tenta ligar aos vizinhos que nos cabe iniciar e que ainda nao tem ligacao.
    # Devolve True se ainda falta ligar a algum (o ciclo principal acorda mais vezes).
    def connect_peers(self):
        now = time.monotonic()
        missing = False
        for peer in self.peer_addresses:
            if not self.initiates(peer):
                continue  # e o vizinho que liga a nos
            
            client = self.peers.get(peer)
            if client is not None and client.session_id is not None:
                continue  # ja ha sessao
            
            missing = True
            if client is None and now >= self.peer_retry_at.get(peer, 0):
                self.connect_peer(peer)
        return missing
    
    
    # Inicia a ligacao TCP a um vizinho sem bloquear o broker: o connect() fica em curso
    # e o selector avisa quando terminar (o socket fica pronto para escrita)
    def connect_peer(self, peer):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind((self.bind, 0))  # sair pelo endereco do broker (o vizinho reconhece-nos pelo IP)
        sock.setblocking(False)

        client = Client(sock, peer)
        client.peer = peer
        client.role = subcontrol.ROLE_BROKER
        client.outgoing = True
        client.connecting = True

        self.clients.add(client)
        self.peers[peer] = client
        sock.connect_ex(peer)  # devolve logo; o resultado chega pelo selector
        self.selector.register(sock, selectors.EVENT_WRITE, data=client)


    # O connect() terminou: se falhou (vizinho ainda nao esta a escuta), fecha e tenta mais
    # tarde; se ligou, passa a ler a ligacao e envia o HELLO como broker
    def finish_connect(self, client):
        error = client.sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
        if error != 0:
            self.close_client(client)
            return

        client.connecting = False
        client.sock.setblocking(True)
        self.selector.modify(client.sock, selectors.EVENT_READ, data=client)
        self.send(client, subcontrol.Hello(subcontrol.ROLE_BROKER, self.data_port, self.broker_id))

    #procura o vizinho da chave peer com este IP (None se o IP nao for de um vizinho)
    def peer_with_ip(self, ip):
        for peer in self.peer_addresses:
            if peer[0] == ip:
                return peer

        return None
    
    
    # Todos os destinos de entregas, cada um com a sua janela: os subscritores e os
    # vizinhos com sessao estabelecida
    def receivers(self):
        subscribers = [c for c in self.sessions.values() if c.role == subcontrol.ROLE_SUBSCRIBER]
        peers = [p for p in self.peers.values() if p.session_id is not None]
        return subscribers + peers

    # Encontra a sessao de um datagrama pelo session_id e pelo endereco UDP de origem.
    # As sessoes que criamos estao em self.sessions; numa ligacao que iniciamos a um vizinho,
    # o session_id foi dado por ele, por isso procura-se tambem nos vizinhos
    def find_session(self, session_id, address):
        client = self.sessions.get(session_id)
        if client is not None and client.data_adress == address:
            return client
        for peer in self.peers.values():
            if peer.outgoing and peer.session_id == session_id and peer.data_adress == address:
                return peer
        return None

    # Propagacao de subscricoes: a cada vizinho anunciam-se (com SUBSCRIBE e UNSUBSCRIBE)
    # os filtros de todos os subscritores locais e de todos os OUTROS vizinhos, com o maior qos
    # pedido para cada um. Nunca se anuncia a um vizinho o que veio dele (split horizon).
    # So se envia a diferenca para o que ja foi anunciado antes.
    def update_announcements(self):
        if self.stopping:
            return
        for peer in list(self.peers.values()):
            if peer.session_id is None:
                continue  # sessao ainda nao estabelecida: anuncia-se quando estiver
            wanted = self.subscriptions.merged_filters(exclude=peer)
            for topic_filter, qos in wanted.items():
                if peer.announced.get(topic_filter) != qos:
                    self.send(peer, subcontrol.Subscribe(qos, topic_filter))
            for topic_filter in peer.announced:
                if topic_filter not in wanted:
                    self.send(peer, subcontrol.Unsubscribe(topic_filter))
            peer.announced = wanted
    
    
    
    # --- Plano de controlo (TCP) ---

    #aceita a ligacao, cria um Client e regista o socket mo selector com o proprio Client
    def accept_client(self):
        sock, adress = self.tcp_socket.accept()
        client = Client(sock, adress)

        self.clients.add(client)
        self.selector.register(sock, selectors.EVENT_READ, data=client)

    #le os bytes. se tiver vazio, o cliente fechou a ligacao e o broker fecha tmb
    #se n, passa os bytes para o frameReader desse cliente. se a mensagem for invalida, fecha so a ligacao
    def handle_client(self, client):
        try:
            data = client.sock.recv(4096)
        except OSError:
            data = b""

        if not data:  # o cliente fechou a ligacao
            self.close_client(client)
            return

        try:
            messages = client.reader.feed(data)
        except subcontrol.ProtocolError:
            self.close_client(client)  # mensagem invalida: fecha so esta ligacao
            return

        for message in messages:
            if not self.handle_message(client, message):
                self.close_client(client)
                return

    #trata da mensagem SubControl
    def handle_message(self, client, message):
        """Trata uma mensagem SubControl; devolve False se a ligacao deve ser fechada."""

        if isinstance(message, subcontrol.Hello): # verifica se o cliente ja tinha a sessao aberta
            if client.session_id is not None or client.outgoing:
                return False  # segundo HELLO na mesma ligacao na mesma ligacao, ou HELLO do lado errado
            
            #um broker so é aceite se for um vizinho da configuracao, e uma so vez
            if message.role == subcontrol.ROLE_BROKER:
                peer = self.peer_with_ip(client.adress[0])
                
                if peer is None or peer in self.peers:
                    return False
                
                client.peer = peer
                self.peers[peer] = client

            client.session_id = self.next_session_id
            self.next_session_id += 1
            client.role = message.role
            client.client_id = message.client_id

            # O IP vem da ligacao TCP; a porta UDP vem do HELLO
            client.data_adress = (client.adress[0], message.data_port) # serve para enviar publicacoes a este subscritor
            self.sessions[client.session_id] = client

            self.send(client, subcontrol.Welcome(client.session_id, self.data_port)) # envia a mensagem de boas vindas com o id da sessao e a porta UDP do broker
            if client.peer is not None:
                self.log(f"sessao {client.session_id} com vizinho {message.client_id} {client.peer[0]} : {client.peer[1]} (ligou se a nos)")
                self.update_announcements()# o novo vizinho fica a saber o que ja nos interessa
                
            return True
        
        # WELCOME: so o recebemos nas ligacoes que iniciamos a um vizinho. O session_id e o
        # que o vizinho atribuiu a esta ligacao; a porta UDP dele vem no WELCOME
        if isinstance(message, subcontrol.Welcome):
            if not client.outgoing or client.session_id is not None:
                return False
            client.session_id = message.session_id
            client.data_adress = (client.peer[0], message.data_port)
            self.log(f"sessao {client.session_id} com o vizinho {client.peer[0]}:{client.peer[1]} (ligamos nos)")
            self.update_announcements()  # o vizinho fica a saber o que ja nos interessa
            return True
        

        if client.session_id is None:
            return False  # qualquer outra mensagem antes do HELLO e um erro

        # se for subscribe pode subscrever. guarda o filtro e responde SUBACK que significa que o broker aceitou a subscricao
        if isinstance(message, subcontrol.Subscribe):
            # subscritores e brokers vizinhos podem subscrever (um vizinho subscreve em nome
            # dos subscritores que estao do lado dele), e so com filtros validos
            if client.role not in (subcontrol.ROLE_SUBSCRIBER, subcontrol.ROLE_BROKER) or not valid_filter(message.topic_filter):
                self.send(client, subcontrol.SubAck(subcontrol.STATUS_ERROR))
                return True

            self.subscriptions.add(client, message.topic_filter, message.qos)
            self.send(client, subcontrol.SubAck(subcontrol.STATUS_OK))
            self.update_announcements()  # propagar aos outros vizinhos, se mudou alguma coisa
            return True

        # se for unsubscribe pode cancelar a subscricao. retira o filtro e responde UNSUBACK que significa que o broker aceitou a cancelacao
        if isinstance(message, subcontrol.Unsubscribe):
            removed = self.subscriptions.remove(client, message.topic_filter)
            status = subcontrol.STATUS_OK if removed else subcontrol.STATUS_ERROR
            self.send(client, subcontrol.UnsubAck(status))
            self.update_announcements()  # propagar aos outros vizinhos, se mudou alguma coisa
            return True

        # SUBACK e UNSUBACK: so um vizinho os envia, em resposta aos nossos anuncios
        if isinstance(message, (subcontrol.SubAck, subcontrol.UnsubAck)):
            return client.role == subcontrol.ROLE_BROKER

        #devolve False, por isso a ligacao e fechada
        if isinstance(message, subcontrol.Bye):
            return False  # terminacao ordenada

        return False  # WELCOME, SUBACK ou UNSUBACK nao sao enviados por clientes
    
    
    # Mensagens de diagnostico para o terminal (stderr); o broker nao escreve registo de entregas
    def log(self, text):
        print(f"{self.broker_id}: {text}", file=sys.stderr, flush=True)



    #envia uma mensagem. Se a ligacao ja tiver caido, ignora o erro: sera fechada na proxima leitura
    def send(self, client, message):
        try:
            client.sock.sendall(subcontrol.encode(message))
        except OSError:
            pass  # a ligacao caiu

    # limpa tudo o que o broker guardava sobre o cliente
    def close_client(self, client):
        self.clients.discard(client)

        # So se apaga a sessao se for nossa: numa ligacao que iniciamos a um vizinho,
        # o session_id foi atribuido por ele e pode coincidir com um dos nossos
        if client.session_id is not None and self.sessions.get(client.session_id) is client:
            self.sessions.pop(client.session_id)

        # Os filtros deste cliente (subscritor ou vizinho) deixam de contar
        self.subscriptions.remove_all(client)

        # Ligacao a um vizinho: esquece-a; se formos nos a iniciar, tenta-se outra vez daqui a 0,5 s
        if client.peer is not None and self.peers.get(client.peer) is client:
            del self.peers[client.peer]
            self.peer_retry_at[client.peer] = time.monotonic() + 0.5
            if client.session_id is not None:
                self.log(f"sessao com o vizinho {client.peer[0]}:{client.peer[1]} terminou")

        # As entregas pendentes deste cliente estao na sua janela: deixam de
        # ser enviadas ou retransmitidas porque o cliente sai de sessions
        client.session_id= None
        
        try:
            self.selector.unregister(client.sock)
        except (KeyError, ValueError):
            pass  # ja nao estava registado

        client.sock.close()
        
        
        #se um subscritor ou um vizinho saiu, os outros vizinhos podem ter deixado de nos enviar alguns topicos
        self.update_announcements()  # propagar aos outros vizinhos, se mudou alguma coisa

    # --- Plano de dados (UDP) ---

    # chegou uma publicacao
    #le o datagrama e interpreta-o. Se for invalido, descarta-o
    def handle_datagram(self):
        data, _adress = self.udp_socket.recvfrom(65535)

        # Verificar se o datagrama tem os campos version e type
        if len(data) < 2:
            return

        # Verificar se o datagrama recebido e um ACK
        if data[1] == eventcast.TYPE_ACK:

            try:
                ack = eventcast.decode_ack(data)
            except eventcast.ProtocolError:
                return

            # Procurar a sessao (de um subscritor ou de um vizinho) a que o ACK pertence,
            # confirmando que veio do endereco UDP dela
            client = self.find_session(ack.session_id, _adress)

            # So subscritores e vizinhos recebem entregas, por isso so eles confirmam
            if client is None or client.role not in (subcontrol.ROLE_SUBSCRIBER, subcontrol.ROLE_BROKER):
                return

            # Entregar o ACK a janela deste subscritor
            now = time.monotonic()
            
            #devolve true se confirmou uma entrega pendente
            confirmed = client.window.on_ack(ack.seq, now)

            # Atualizar o temporizador da expulsao apenas se o ACK confirmou
            # uma transmissao que ainda estava pendente
            if confirmed:

                if client.window.has_pending():
                    # O Subscriber confirmou uma entrega, logo continua ativo
                    client.unconfirmed_since = now
                else:
                    # Todas as transmissoes deste Subscriber foram confirmadas
                    client.unconfirmed_since = None

                # A janela pode ter crescido: enviar o que estava na fila
                self.send_ready(client)

            # O ACK ja foi tratado
            return
        
        
        # Codigo que ja existia para receber publicacoes
        try:
            publication = eventcast.decode_publish(data)
        except eventcast.ProtocolError:
            return  # datagrama invalido: descarta



        # So se aceitam publicacoes de um publicador ou de um vizinho com sessao aberta,
        # vindas do endereco UDP dessa sessao
        sender = self.find_session(publication.session_id, _adress)

        if sender is None or sender.role not in (subcontrol.ROLE_PUBLISHER, subcontrol.ROLE_BROKER):
            return

        # Criar ACK para confirmar a rececao da publicacao
        ack = eventcast.Ack(
            session_id=publication.session_id,
            seq=publication.seq
        )

        # Enviar ACK ao Publisher
        self.udp_socket.sendto(
            eventcast.encode_ack(ack),
            _adress
        )
        
         # Retransmissao de uma publicacao que ja tinhamos recebido deste emissor (o ACK
        # perdeu-se): ja foi confirmada outra vez acima, e ja tinha sido encaminhada
        if not sender.first_time(publication.seq):
            return
        
        #topico invalido: ja foi confirmado (para o publicador nao retransmitir para sempre), mas nao é encaminhado a ninguem
        if not valid_topic(publication.topic):
            return

        # Pede a tabela os interessados (subscritores locais e vizinhos que anunciaram um filtro
        # correspondente) e entrega uma copia a cada um. Nunca se devolve a publicacao ao
        # vizinho de onde ela veio (split horizon)
        interested = self.subscriptions.interested(publication.topic, publication.qos)

        for target, qos in interested.items():
            if target is not sender:
                self.deliver(target, publication, qos)

    #cria a cópia como antes, mas com seq=0: é a janela deste subscritor que lhe dá o seu seq. 
    # Mete-a na fila da janela, e tenta enviar
    def deliver(self, subscriber, publication, qos):
        """Entrega uma copia da publicacao a um subscritor, atraves da sua janela."""

        copy = eventcast.Publish(
            session_id=subscriber.session_id,# sessao a que esta entrega pertence
            seq=0,# a janela do subscritor atribui o seq no envio
            message_id=publication.message_id,# identificador de ponta a ponta: nunca muda
            qos=qos,# garantia desta entrega
            topic=publication.topic,
            payload=publication.payload,
        )

        subscriber.window.enqueue(copy)
        self.send_ready(subscriber)

    #envia ao subscritor as entregas da fila que cabem na sua janela
    def send_ready(self, subscriber):

        now = time.monotonic()

        for _copy, datagram in subscriber.window.ready_to_send(now):

            # Iniciar o temporizador da expulsao se ainda nao existir
            if subscriber.unconfirmed_since is None:
                subscriber.unconfirmed_since = now

            # Enviar a publicacao ao Subscriber
            self.udp_socket.sendto(datagram, subscriber.data_adress)

    #percorre os subscritores e pede a cada janela o que tem de ser retransmitido.
    def retransmit_pending(self):
        # Obter o instante atual
        now = time.monotonic()

        for client in self.receivers():
            for datagram in client.window.due_retransmissions(now):
                self.udp_socket.sendto(datagram, client.data_adress)

    
    def evict_inactive(self):
        # Obter o instante atual
        now = time.monotonic()

        # Percorrer os clientes ligados
        for client in list(self.clients):

            # Apenas os Subscribers podem ser expulsos por falta de ACK
            if client.role != subcontrol.ROLE_SUBSCRIBER:
                continue

            # Ignorar Subscribers sem transmissoes pendentes
            if client.unconfirmed_since is None:
                continue

            # Verificar se ultrapassou o tempo permitido sem confirmar
            if now - client.unconfirmed_since >= self.evict_after:

                # Fechar a sessao e eliminar as transmissoes pendentes
                self.close_client(client)
