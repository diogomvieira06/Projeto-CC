# Gerir sessoes TCP, sockets UDP e entregas aos interessados, com filas e confirmacoes independentes por destinatario.
# Aplicar duration e evict_after: fechar a sessao e descartar pendencias do subscritor inativo no prazo exigido; nao escrever registo de entregas do broker.
import selectors
import socket
import time


class Broker:
    def __init__(self, broker_id, config):
        # Inicializa o broker
        self.broker_id = broker_id
        self.config = config

        self.bind = config["bind"]
        self.control_port = int(config["control_port"])
        self.data_port = int(config["data_port"])
        self.duration = int(config["duration"])
        self.evict_after = int(config["evict_after"])

        self.tcp_socket = None
        self.udp_socket = None



        def start(self):
            # Socket TCP para o protocolo SubControl
            self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.tcp_socket.bind((self.bind, self.control_port))
            self.tcp_socket.listen()
    
            # Socket UDP para o protocolo EventCast
            self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.udp_socket.bind((self.bind, self.data_port))
    
            print(f"Broker {self.broker_id} iniciado")
            print(f"TCP: {self.bind}:{self.control_port}")
            print(f"UDP: {self.bind}:{self.data_port}")



    def accept_client(self):
        """Espera até um cliente se ligar, devolve o socket e o endereco do cliente"""
        client_socket, client_address = self.tcp_socket.accept()
    
        print(f"Nova ligação TCP de {client_address}")
    
        return client_socket, client_address
    
    
    
    
    
    def run(self):
        self.start()
    
        selector = selectors.DefaultSelector()#permite viiar varios sockets ao msm tempo, sem bloquear a execucao do programa
    
        selector.register(
            self.tcp_socket,
            selectors.EVENT_READ,
            data="tcp"
        )
    
        selector.register(
            self.udp_socket,
            selectors.EVENT_READ,
            data="udp"
        )
    
        end_time = time.monotonic() + self.duration
    
        try:
            while time.monotonic() < end_time:
                remaining = end_time - time.monotonic()
    
                events = selector.select(timeout=max(0, remaining))
    
                for key, mask in events:
    
                    if key.data == "tcp":
                        client_socket, client_address = self.accept_client()
                        client_socket.close()
    
                    elif key.data == "udp":
                        data, address = self.udp_socket.recvfrom(65535)
                        print(f"Mensagem UDP recebida de {address}")
    
        finally:
            selector.close()
            self.tcp_socket.close()
            self.udp_socket.close()