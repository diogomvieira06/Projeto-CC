# Estabelecer sessao, aplicar subscribe e acoes at contadas desde o arranque, receber publicacoes e terminar apos duration.
# Confirmar entregas e registar repeticoes em G1; em G2, registar cada publicacao uma unica vez, sem exigir ordenacao (secs. 4 e 5.2).

#O subscritor é o processo que recebe as publicações: abre uma sessão com o broker, 
# diz-lhe que tópicos quer, e escreve no log cada publicação que chega, até acabar o tempo (duration).


import socket
import time
import select
from protocols import subcontrol
from protocols import eventcast
from common.delivery_log import write_log

class Subscriber:
    ##__init__ guarda as as informcacoes do suncritor
    def __init__(self, subscriber_id, config):
        self.subscriber_id = subscriber_id # Identificador do subscritor

        self.broker_control = config["broker_control"] # Endereco do controlo do broker
        self.log_path = config["log"] # Caminho para o ficheiro de log
        self.duration = config["duration"] # Duracao da sessao do subscritor

        self.subscriptions = config.get("subscribe", []) # Topicos aos quais o subscritor esta inscrito
        self.actions = config.get("at", []) # Acoes a serem executadas pelo subscritor
        
        self.tcp_socket = None # Socket TCP para o controlo do broker
        self.udp_socket = None # Socket UDP para receber publicacoes
        self.session_id = None # Identificador da sessao do subscritor
        self.broker_data_port = None # Porta de dados do broker
        self.local_data_port = None # Porta de dados local do subscritor

        self.control_reader = subcontrol.FrameReader() # Leitor de frames para o controlo do broker
        self.control_messages = [] # Lista de mensagens de controlo recebidas do broker
        self.received_messages = set()#publicações registadas em G2

    def open_udp_socket(self):
        self.udp_socket = socket.socket( # Criar socket UDP para receber publicacoes
            socket.AF_INET, # Familia de enderecos IPv4
            socket.SOCK_DGRAM # Criar socket UDP
        )

        self.udp_socket.bind(("", 0)) # Aceitar dados nas interdaces locais e deixar o sistema escolher a porta
        self.local_data_port = self.udp_socket.getsockname()[1] # Obter a porta local escolhida pelo sistema

    #ligar subscriber ao broker
    def connect_to_broker(self, deadline):
        while True: 
            self.tcp_socket = socket.socket(
                socket.AF_INET, # familia de enderecos IPv4
                socket.SOCK_STREAM # criar socket TCP
            )

            try:
                self.tcp_socket.connect(self.broker_control)# tenta ligar ao broker
                break

            except OSError: #broker ainda nao esta a escuta
                self.tcp_socket.close()
                self.tcp_socket = None

                if time.monotonic() >= deadline:
                    raise

                time.sleep(0.5) # espera antes de tentar outra vez

        #Criar mensagem Hello para o broker de controlo
        hello = subcontrol.Hello(
            role=subcontrol.ROLE_SUBSCRIBER,#indicar q o papel do cliente e subscritor
            data_port=self.local_data_port,# porta de dados local do subscritor
            client_id=self.subscriber_id#id do subscritor
        )

        self.tcp_socket.sendall(subcontrol.endcode(hello)) #envia mensagem Hello para o broker de controlo por TCP
        

        self.tcp_socket.connect(self.broker_control) # Estabelecer ligacao TCP com o broker de controlo

        hello = subcontrol.Hello( # Criar mensagem Hello para o broker de controlo
            role=subcontrol.ROLE_SUBSCRIBER, # Indicar que o papel do cliente e subscritor
            data_port=self.local_data_port, # Porta de dados local do subscritor
            client_id=self.subscriber_id # Identificador do subscritor
        )

        self.tcp_socket.sendall(subcontrol.encode(hello)) # Enviar mensagem Hello para o broker de controlo por TCP


    def receive_control_messages(self):
        while not self.control_messages: # Continuar a receber mensagens de controlo enquanto a lista estiver vazia
            data = self.tcp_socket.recv(4096) # Receber dados do broker de controlo por TCP, com limite de 4096 bytes

            if not data: # Se nao houver dados recebidos
                raise ConnectionError("Broker fechou a ligação TCP") 

            messages = self.control_reader.feed(data) # Junta os bytes e retorna mensagens completas
            self.control_messages.extend(messages) # Adicionar mensagens completas à lista de mensagens de controlo

        return self.control_messages.pop(0) # Retornar a primeira mensagem de controlo recebida


    def receive_welcome(self):
        message = self.receive_control_messages() # Receber a primeira mensagem de controlo

        if not isinstance(message, subcontrol.Welcome): # Verificar se a mensagem recebida e do tipo Welcome
            raise ValueError("Era esperada uma mensagem Welcome")

        self.session_id = message.session_id # Armazenar o session_id recebido na mensagem Welcome
        self.broker_data_port = message.data_port # Armazenar a porta de dados do broker recebida na mensagem Welcome


    #Envia ao Broker um pedido para receber publicações de um determinado tópico.
    def subscribe(self, topic_filter, qos):

        # Criar mensagem de subscrição
        message = subcontrol.Subscribe(
            qos=qos,
            topic_filter=topic_filter
        )

        # Enviar a mensagem pelo TCP
        self.tcp_socket.sendall(subcontrol.encode(message))

        # Esperar pela confirmação do Broker
        response = self.receive_control_messages()

        # Verificar se recebemos um SubAck - mensagem de confirmação que o Broker envia ao Subscriber para indicar se aceitou ou rejeitou uma subscrição.
        if not isinstance(response, subcontrol.SubAck):
            raise subcontrol.ProtocolError(
                "Era esperada uma mensagem SubAck"
            )

        # Verificar se a subscrição foi aceite
        if response.status != subcontrol.STATUS_OK:
            raise subcontrol.ProtocolError(
                f"Subscrição rejeitada: {topic_filter}"
            )


    def unsubscribe(self, topic_filter):

        # Criar mensagem de cancelamento
        message = subcontrol.Unsubscribe(
            topic_filter=topic_filter
        )

        # Enviar o pedido ao Broker
        self.tcp_socket.sendall(subcontrol.encode(message))

        # Esperar confirmação
        response = self.receive_control_messages()

        if not isinstance(response, subcontrol.UnsubAck):
            raise subcontrol.ProtocolError(
                "Era esperada uma mensagem UnsubAck"
            )

        if response.status != subcontrol.STATUS_OK:
            raise subcontrol.ProtocolError(
                f"Cancelamento rejeitado: {topic_filter}"
            )


    def receive_publication(self, log_file):

        # Receber publicação UDP
        data, address = self.udp_socket.recvfrom(65535)

        # Interpretar os bytes utilizando EventCast
        try:
            message = eventcast.decode_publish(data)

        except eventcast.ProtocolError:
            return

        # Identificar a publicação
        message_key = (message.topic, message.message_id)

        # G2: não registar a mesma publicação duas vezes
        if message.qos == 2:

            if message_key in self.received_messages:
                return

            self.received_messages.add(message_key)

        # Em G1 registamos também as repetições
        write_log(
            log_file,
            self.subscriber_id,
            message.topic,
            eventcast.format_message_id(message.message_id)
        )





    def run(self):

        # Instante em que o Subscriber arrancou
        start_time = time.monotonic()

        # Instante em que deve terminar
        end_time = start_time + self.duration

        # Ordenar as ações at pela hora de execução
        actions = sorted(
            self.actions,
            key=lambda action: action["time"]
        )

        action_index = 0

        try:
            # Abrir socket UDP
            self.open_udp_socket()

            # Estabelecer ligação TCP e receber Welcome
            self.connect_to_broker(end_time)
            self.receive_welcome()

            # Aplicar subscrições iniciais
            for subscription in self.subscriptions:
                self.subscribe(
                    subscription["filter"],
                    subscription["qos"]
                )

            # Abrir ficheiro de log
            with open(self.log_path, "w", encoding="utf-8") as log_file:

                while time.monotonic() < end_time:

                    elapsed = time.monotonic() - start_time

                    # Executar ações programadas
                    while (
                        action_index < len(actions)
                        and actions[action_index]["time"] <= elapsed
                    ):

                        action = actions[action_index]

                        if action["action"] == "subscribe":
                            self.subscribe(
                                action["filter"],
                                action["qos"]
                            )

                        elif action["action"] == "unsubscribe":
                            self.unsubscribe(
                                action["filter"]
                            )

                        action_index += 1
                        elapsed = time.monotonic() - start_time

                    # Tempo máximo de espera
                    timeout = max(0, end_time - time.monotonic())

                    # Esperar apenas até à próxima ação at
                    if action_index < len(actions):

                        next_action = (
                            start_time + actions[action_index]["time"]
                        )

                        timeout = min(
                            timeout,
                            max(0, next_action - time.monotonic())
                        )

                    # Esperar por dados TCP ou UDP
                    readable, _, _ = select.select(
                        [self.tcp_socket, self.udp_socket],
                        [],
                        [],
                        timeout
                    )

                    for sock in readable:

                        if sock == self.udp_socket:
                            self.receive_publication(log_file)

                        elif sock == self.tcp_socket:

                            data = self.tcp_socket.recv(4096)

                            if not data:
                                return

                            messages = self.control_reader.feed(data)

                            for message in messages:

                                if isinstance(message, subcontrol.Bye):
                                    return

                                self.control_messages.append(message)

        finally:

            # Terminar sessão TCP
            if self.tcp_socket is not None:

                try:
                    self.tcp_socket.sendall(
                        subcontrol.encode(subcontrol.Bye())
                    )
                except OSError:
                    pass

                self.tcp_socket.close()

            # Fechar socket UDP
            if self.udp_socket is not None:
                self.udp_socket.close()