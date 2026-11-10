# Estabelecer sessao, aplicar subscribe e acoes at contadas desde o arranque, receber publicacoes e terminar apos duration.
# Confirmar entregas e registar repeticoes em G1; em G2, registar cada publicacao uma unica vez, sem exigir ordenacao (secs. 4 e 5.2).
import socket
from protocols import subcontrol

class Subscriber:
    def __init__(self, subscriber_id, config):
        self.subscriber_id = subscriber_id # Identificador do subscritor

        self.broker_control = config["broker_control"] # Endereco do controlo do broker
        self.log_path = config["log_path"] # Caminho para o ficheiro de log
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

    def open_udp_socket(self):
        self.udp_socket = socket.socket( # Criar socket UDP para receber publicacoes
            socket.AF_INET, # Familia de enderecos IPv4
            socket.SOCK_DGRAM # Criar socket UDP
        )

        self.udp_socket.bind(("", 0)) # Aceitar dados nas interdaces locais e deixar o sistema escolher a porta
        self.local_data_port = self.udp_socket.getsockname()[1] # Obter a porta local escolhida pelo sistema


    def connect_to_broker(self):
        self.tcp_socket = socket.socket(
            socket.AF_INET, # Familia de enderecos IPv4
            socket.SOCK_STREAM # Criar socket TCP
        )

        self.tcp_socket.connect(self.broker_control) # Estabelecer ligacao TCP com o broker de controlo

        hello = subcontrol.Hello( # Criar mensagem Hello para o broker de controlo
            role=subcontrol.ROLE_SUBSCRIBER, # Indicar que o papel do cliente e subscritor
            data_port=self.local_data_port, # Porta de dados local do subscritor
            client_id=self.subscriber_id # Identificador do subscritor
        )

        self.tcp_socket.sendall(hello.serialize()) # Enviar mensagem Hello para o broker de controlo por TCP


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