# Estabelecer sessao, descobrir a porta UDP pelo SubControl e gerar conteudo sintetico para cada publish, respeitando count, rate e qos.
# Esperar start_after desde a sessao; registar cada publicacao original e manter retransmissoes ate confirmar tudo ou esgotar drain apos a ultima publicacao.

# Estabelecer sessão, descobrir a porta UDP pelo SubControl
# e gerar conteúdo sintético para cada publish, respeitando count, rate e qos.
# Esperar start_after desde a sessão; registar cada publicação original
# e manter retransmissões até confirmar tudo ou esgotar drain.

import select
import socket
import time

from common.delivery_log import write_log
from  common.reliability import SendWindow
from protocols import subcontrol, eventcast


class Publisher:

    def __init__(self, publisher_id, config):

        # ID do Publisher (ex: pub1)
        self.publisher_id = publisher_id
        self.config = config

        # Endereço TCP do Broker
        self.broker_host, self.broker_control_port = config["broker_control"]

        # Ficheiro onde vamos registar as publicações
        self.log_path = config["log"]

        # Tempo de espera depois de estabelecer a sessão
        self.start_after = config["start_after"]

        # Tempo máximo reservado às retransmissões
        self.drain = config["drain"]

        # Lista de fluxos com tópicos, QoS, count e rate
        self.publications = config.get("publish", [])

        # Sockets TCP e UDP
        self.tcp_socket = None
        self.udp_socket = None

        # ID da sessão atribuído pelo Broker
        self.session_id = None

        # Porta UDP do Broker
        self.broker_data_port = None


        # Identificador das publicações
        self.message_id = 0
        
        #janela deslizante para o broker: atribui numeros de sequencia
        #guarda as publicacoes por confirmar e decide o q envirar e retransmitir
        self.window = SendWindow()
        
        #instante do primeiro envio da ultima publicacao (o drain conta a partir daqui)
        self.last_publish_at = None

        

    def connect(self):

        # Criar socket UDP e obter a porta atribuída
        self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_socket.bind(("0.0.0.0", 0))

        # Permitir verificar ACKs sem bloquear o Publisher
        self.udp_socket.setblocking(False)

        local_data_port = self.udp_socket.getsockname()[1]

        # Estabelecer ligação TCP com o Broker
        # enquanto o Broker ainda nao estiver a escuta
        #tenta ligar, se o broker ainda nao estiver a escurta, fecha o socket, espera meio segundo e tenta com um socket novo
        deadline = time.monotonic() + self.start_after + self.drain#é o tempo q o proprio publicador fica vivo sem contar com as publicacoes

        while True:
            self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

            try:
                self.tcp_socket.connect(
                    (self.broker_host, self.broker_control_port)
                )
                break # Ligou: sai do ciclo

            except OSError: # Broker ainda nao esta a escuta
                self.tcp_socket.close()
                self.tcp_socket = None

                if time.monotonic() >= deadline: # Esgotou o tempo: desiste
                    raise

                time.sleep(0.5) # Espera um pouco antes de tentar outra vez

        # Identificar o Publisher perante o Broker
        hello = subcontrol.Hello(
            role=subcontrol.ROLE_PUBLISHER,
            data_port=local_data_port,
            client_id=self.publisher_id
        )

        # Enviar mensagem Hello através do TCP
        self.tcp_socket.sendall(subcontrol.encode(hello))

        # Aguardar a resposta Welcome do Broker
        reader = subcontrol.FrameReader()

        while True:

            # Receber bytes enviados pelo Broker
            data = self.tcp_socket.recv(4096)

            # Verificar se o Broker fechou a ligação
            if not data:
                raise ConnectionError(
                    "O Broker fechou a ligação antes do Welcome"
                )

            # Reconstruir mensagens completas a partir dos bytes
            messages = reader.feed(data)

            if messages:

                # Obter a primeira mensagem recebida
                welcome = messages[0]

                # Confirmar que a mensagem é do tipo Welcome
                if not isinstance(welcome, subcontrol.Welcome):
                    raise subcontrol.ProtocolError(
                        "Era esperada uma mensagem Welcome"
                    )

                # Guardar o ID da sessão atribuído pelo Broker
                self.session_id = welcome.session_id

                # Guardar a porta UDP do Broker
                self.broker_data_port = welcome.data_port

                # Terminar o ciclo após receber o Welcome
                break


    #gera uma publicacao e meta-a na fila da janela
    #o seq é atribuido qnd for enviada
    def generate(self, topic, qos, payload):
        self.message_id += 1
        
        message = eventcast.Publish(
            session_id=self.session_id,
            seq=0,
            message_id=self.message_id,
            qos = qos,
            topic = topic,
            payload = payload
        )
        
        self.window.enqueue(message)
    
    #envia as publicacoes da fila q cabem na janela e regista cada uma no log
    def send_ready(self, log_file):
        now = time.monotonic()
        
        for message, datagram in self.window.ready_to_send(now):
            
            #enviar UDP para o broker
            self.udp_socket.sendto(
                datagram,
                (self.broker_host, self.broker_data_port)
            )
                
            #a publicacao é publicada no primeiro envio: é ai q se regista
            self.last_publish_at = now
            write_log(
                log_file,
                self.publisher_id,
                message.topic,
                eventcast.format_message_id(message.message_id)
            )
        
    



    #le os acks que chegaram e retira de pending as publicacoes confirmadas
    def receive_acks(self):

        # Verificar os ACKs recebidos sem bloquear
        while True:
            try:
                data, address = self.udp_socket.recvfrom(65535)

            # Nao existem mais datagramas para receber
            except BlockingIOError:
                break

            # Verificar se o datagrama veio do Broker
            if address[0] != socket.gethostbyname(self.broker_host):
                continue

            if address[1] != self.broker_data_port:
                continue

            # Interpretar o ACK recebido
            try:
                ack = eventcast.decode_ack(data)
            except eventcast.ProtocolError:
                continue

            # Verificar se o ACK pertence a esta sessao
            if ack.session_id != self.session_id:
                continue

            # Remover a publicacao confirmada
            self.window.on_ack(ack.seq, time.monotonic())

    #reenvia o q a janela mandar: perdas detetadas por fast retransmit e timeouts
    def retransmit_pending(self):
        
        for datagram in self.window.due_retransmissions(time.monotonic()):
            #retransmitir exatamente o mesmo datagrama
            self.udp_socket.sendto(
                datagram,
                (self.broker_host, self.broker_data_port)
            )


    #substitui os time.sleep: enquanto espera, trata ACKs, envios e retransmissoes
    def wait_with_reliability(self, seconds, stop_when_confirmed=False, log_file=None):

        # Calcular o instante em que termina a espera
        end_time = time.monotonic() + seconds

        while time.monotonic() < end_time:

            # Verificar se chegaram ACKs do Broker
            self.receive_acks()

            # Enviar o que couber na janela (a janela pode ter crescido com os ACKs)
            if log_file is not None:
                self.send_ready(log_file)

            # Retransmitir o que a janela mandar
            self.retransmit_pending()

            # Durante o drain, terminar se tudo estiver enviado e confirmado
            if stop_when_confirmed and self.window.is_idle():
                break

            # Esperar ate chegar um ACK, ate ao proximo temporizador ou ate ao fim
            # da espera (no maximo 50 ms). O select acorda logo quando chega um ACK,
            # o que tambem torna a medicao do RTT mais exata
            now = time.monotonic()
            timeout = min(0.05, end_time - now)
            deadline = self.window.next_deadline()
            if deadline is not None:
                timeout = min(timeout, deadline - now)
            select.select([self.udp_socket], [], [], max(0.0, timeout))

        # Processar ACKs que chegaram no final da espera
        self.receive_acks()

    # Gera as publicacoes de todos os fluxos ao mesmo tempo, cada um ao seu ritmo
    # (os fluxos correm em paralelo, nao um a seguir ao outro)
    def publish_all(self, log_file):

        start = time.monotonic()

        # Estado de cada fluxo: quantas ja gerou e quando gera a proxima
        #nao podiamos ter feito em threads, os 2 fluxos partilham a mesma janela, o mesmo socket UDP e o mesmo contador message_id
        flows = []
        for flow in self.publications:
            flows.append({
                "topic": flow["topic"],
                "qos": flow["qos"],
                "count": flow["count"],
                "interval": 1.0 / flow["rate"],  # tempo entre publicacoes deste fluxo
                "generated": 0, # publicacoes ja geradas
                "next_at": start,# instante da proxima publicacao
            })

        while True:
            now = time.monotonic()

            # Cada fluxo cuja hora ja chegou gera a sua publicacao
            for flow in flows:
                while flow["generated"] < flow["count"] and flow["next_at"] <= now:
                    payload = f"reading={flow['generated']}".encode("utf-8")
                    self.generate(flow["topic"], flow["qos"], payload)
                    flow["generated"] += 1
                    
                    # a proxima conta a partir da hora marcada, para os atrasos nao se acumularem
                    flow["next_at"] += flow["interval"]

            # Enviar o que couber na janela (e registar no log)
            self.send_ready(log_file)

            # Instantes das proximas publicacoes dos fluxos que ainda nao acabaram
            unfinished = [flow["next_at"] for flow in flows if flow["generated"] < flow["count"]]
            if not unfinished:
                break  # todos os fluxos geraram o seu count: segue-se o drain

            # Esperar ate a proxima publicacao de algum fluxo,
            # a tratar ACK, envios e retransmissoes entretanto
            self.wait_with_reliability(
                max(0.0, min(unfinished) - time.monotonic()),
                log_file=log_file
            )
    
    # Coordena o funcionamento do publisher
    def run(self):
        try:
            # Estabelecer sessão TCP com o Broker
            self.connect()

            # Esperar start_after segundos após a sessão
            self.wait_with_reliability(self.start_after)

            # Abrir o ficheiro de log
            with open(self.log_path, "w", encoding="utf-8") as log_file:

                # Gerar e enviar as publicacoes de todos os fluxos, em paralelo
                self.publish_all(log_file)

                # Drain: continuar a enviar o que ficou na fila e a retransmitir ate
                # estar tudo confirmado, ou ate passarem drain segundos depois do
                # envio da ultima publicacao (o prazo avanca enquanto a fila esvazia)
                while not self.window.is_idle() and self.last_publish_at is not None:
                    remaining = self.last_publish_at + self.drain - time.monotonic()
                    if remaining <= 0:
                        break
                    self.wait_with_reliability(
                        remaining,
                        stop_when_confirmed=True,
                        log_file=log_file
                    )

        finally:
            # Fechar os sockets ao terminar
            if self.tcp_socket is not None:
                self.tcp_socket.close()

            if self.udp_socket is not None:
                self.udp_socket.close()