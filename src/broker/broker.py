# Gerir sessoes TCP, sockets UDP e entregas aos interessados, com filas e confirmacoes independentes por destinatario.
# Aplicar duration e evict_after: fechar a sessao e descartar pendencias do subscritor inativo no prazo exigido; nao escrever registo de entregas do broker.
import selectors
import socket
import time

from broker.subscriptions import SubscriptionTable
from protocols import eventcast, subcontrol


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
        self.seq = 0 # nr de sequencia das entregas a este cliente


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
                events = self.selector.select(timeout=max(0, remaining))

                for key, _mask in events:
                    if key.data == "listen":
                        self.accept_client()
                    elif key.data == "udp":
                        self.handle_datagram()
                    else:
                        self.handle_client(key.data)  # key.data e o Client desse socket
        finally:
            for client in list(self.clients):
                self.close_client(client)
            self.selector.close()
            self.tcp_socket.close()
            self.udp_socket.close()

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
        if isinstance(message, subcontrol.Hello):# verifica se o cliente ja tinha a sessao aberta
            if client.session_id is not None:
                return False  # segundo HELLO na mesma ligacao
            client.session_id = self.next_session_id
            self.next_session_id += 1
            client.role = message.role
            client.client_id = message.client_id

            # O IP vem da ligacao TCP; a porta UDP vem do HELLO
            client.data_adress = (client.adress[0], message.data_port)# serve para enviar publicacoes a este subscritor
            self.sessions[client.session_id] = client
            self.send(client, subcontrol.Welcome(client.session_id, self.data_port))# envia a mensagem de boas vindas com o id da sessao e a porta UDP do broker
            return True

        if client.session_id is None:
            return False  # qualquer outra mensagem antes do HELLO e um erro

        # se for subscribe pode subscrever. guarda o filtro e responde SUBACK que significa que o broker aceitou a subscricao
        if isinstance(message, subcontrol.Subscribe):
            if client.role != subcontrol.ROLE_SUBSCRIBER:
                self.send(client, subcontrol.SubAck(subcontrol.STATUS_ERROR))
                return True
            self.subscriptions.add(client.session_id, message.topic_filter, message.qos)
            self.send(client, subcontrol.SubAck(subcontrol.STATUS_OK))
            return True

        # se for unsubscribe pode cancelar a subscricao. retira o filtro e responde UNSUBACK que significa que o broker aceitou a cancelacao
        if isinstance(message, subcontrol.Unsubscribe):
            removed = self.subscriptions.remove(client.session_id, message.topic_filter)
            status = subcontrol.STATUS_OK if removed else subcontrol.STATUS_ERROR
            self.send(client, subcontrol.UnsubAck(status))
            return True

        #devolve False, por isso a ligacao e fechada
        if isinstance(message, subcontrol.Bye):
            return False  # terminacao ordenada

        return False  # WELCOME, SUBACK ou UNSUBACK nao sao enviados por clientes

    #envia uma mensagem. Se a ligacao ja tiver caido, ignora o erro: sera fechada na proxima leitura
    def send(self, client, message):
        try:
            client.sock.sendall(subcontrol.encode(message))
        except OSError:
            pass  # a ligacao caiu

    # limpa tudo o que o broker guardava sobre o cliente
    def close_client(self, client):
        self.clients.discard(client)
        if client.session_id is not None:
            self.sessions.pop(client.session_id, None)
            self.subscriptions.remove_all(client.session_id)
            client.session_id = None
        try:
            self.selector.unregister(client.sock)
        except (KeyError, ValueError):
            pass  # ja nao estava registado
        client.sock.close()

    # --- Plano de dados (UDP) ---

    # chegou uma publicacao
    #le o datagrama e interpreta-o. Se for invalido, descarta-o
    def handle_datagram(self):
        data, _adress = self.udp_socket.recvfrom(65535)

        try:
            publication = eventcast.decode_publish(data)
        except eventcast.ProtocolError:
            return  # datagrama invalido: descarta

        # So se aceitam publicacoes de um publicador com sessao aberta
        publisher = self.sessions.get(publication.session_id)
        if publisher is None or publisher.role != subcontrol.ROLE_PUBLISHER:
            return

        #pede a tabela os interessados e entrega uma copia a cada um
        interested = self.subscriptions.interested(publication.topic, publication.qos)
        for session_id, qos in interested.items():
            self.deliver(self.sessions[session_id], publication, qos)


    
    def deliver(self, subscriber, publication, qos):
        """Envia uma copia da publicacao a um subscritor."""
        subscriber.seq = eventcast.next_seq(subscriber.seq)
        copy = eventcast.Publish(
            session_id=subscriber.session_id,     # sessao a que esta entrega pertence
            seq=subscriber.seq,                   # seq proprio do broker para este subscritor
            message_id=publication.message_id,    # identificador de ponta a ponta: nunca muda
            qos=qos,                              # garantia desta entrega
            topic=publication.topic,
            payload=publication.payload,
        )
        self.udp_socket.sendto(eventcast.encode_publish(copy), subscriber.data_adress)