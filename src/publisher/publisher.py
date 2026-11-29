# Estabelecer sessao, descobrir a porta UDP pelo SubControl e gerar conteudo sintetico para cada publish, respeitando count, rate e qos.
# Esperar start_after desde a sessao; registar cada publicacao original e manter retransmissoes ate confirmar tudo ou esgotar drain apos a ultima publicacao.

# Estabelecer sessão, descobrir a porta UDP pelo SubControl
# e gerar conteúdo sintético para cada publish, respeitando count, rate e qos.
# Esperar start_after desde a sessão; registar cada publicação original
# e manter retransmissões até confirmar tudo ou esgotar drain.

import socket
import time

from common.delivery_log import write_log
from protocols import subcontrol, eventcast
from collections import deque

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

        # Número de sequência das transmissões
        self.seq = 0

        # Identificador das publicações
        self.message_id = 0

        # Publicacoes enviadas que ainda aguardam ACK do Broker
        # seq -> (datagram, sent_at)
        self.pending = {}
        # Publicacoes que ainda aguardam oportunidade de envio
        # Cada entrada contem (topic, qos, payload)
        self.queued = deque()

        # Instante a partir do qual podemos enviar a proxima publicacao
        self.next_send_at = 0.0

        # Instante em que foi enviada a ultima publicacao original
        self.last_publish_at = None
        
        # Tempo de espera por ACK antes de retransmitir
        self.retry_interval = 1.0

        # Janela de congestao (TCP Reno)
        self.cwnd = 1.0

        # Limiar entre Slow Start e Congestion Avoidance
        self.ssthresh = 8.0

        #  Tamanho maximo permitido para a janela
        self.max_window = 32

        # Primeiro numero de sequencia da janela
        self.send_base = 1

        # Transmissoes confirmadas fora de ordem
        self.acked = set() 

        # Publicacoes pendentes quando ocorreu a ultima reducao da janela
        self.recovery_pending = set()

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


    def publish(self, topic, qos, payload, log_file):

        # Identificador único da publicação neste processo
        self.message_id += 1

        # Número de sequência da transmissão
        self.seq = eventcast.next_seq(self.seq)

        # Construir a publicação
        message = eventcast.Publish(
            session_id=self.session_id,
            seq=self.seq,
            message_id=self.message_id,
            qos=qos,
            topic=topic,
            payload=payload
        )

        # Converter a publicação em bytes
        data = eventcast.encode_publish(message)

        # Guardar a publicacao enquanto aguardamos o ACK
        self.pending[message.seq] = (
            data,
            time.monotonic()
        )

        #  Enviar por UDP para o Broker
        self.udp_socket.sendto(
            data,
            (self.broker_host, self.broker_data_port)
        )
        
        # Guardar o instante do envio da publicacao original
        self.last_publish_at = time.monotonic()


        # Registar a publicação original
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

            # !!!!!!!!!importante!!!!!!!!!!!!!!!!Ignorar ACKs de transmissoes que ja nao estao pendentes
            # -Se recebermos duas vezes o ACK da mesma publicação, não podemos aumentar a janela duas vezes.
            if ack.seq not in self.pending:
                continue

            # Remover a publicacao confirmada
            self.pending.pop(ack.seq, None)

            # Retirar a publicacao do episodio de recuperacao
            self.recovery_pending.discard(ack.seq)

            # Guardar o ACK, mesmo que tenha chegado fora de ordem
            self.acked.add(ack.seq)

            # Avancar a janela enquanto as primeiras posicoes
            # estiverem confirmadas
            while self.send_base in self.acked:
                self.acked.remove(self.send_base)
                self.send_base = eventcast.next_seq(self.send_base)

            # Atualizar a janela de congestao quando chega um ACK novo
            if self.cwnd < self.ssthresh:

                # Slow Start: aumentar 1 por ACK
                self.cwnd += 1.0

            else:

                # Congestion Avoidance: crescimento mais lento
                self.cwnd += 1.0 / self.cwnd

            # Respeitar o tamanho maximo da janela
            self.cwnd = min(self.cwnd, self.max_window)

        #reenvia o mesmo datagrama de cada publicacao q nao foi confirmada em retry_interval(1 segundo)
    def retransmit_pending(self):

        # Obter o instante atual
        now = time.monotonic()

        # Indicar se ocorreu algum timeout nesta verificacao
        timeout_occurred = False

        # Percorrer as publicacoes pendentes de ACK
        for seq, (data, sent_at) in list(self.pending.items()):

            # Verificar se terminou o tempo de espera pelo ACK
            if now - sent_at >= self.retry_interval:

                # Assinalar que ocorreu um timeout
                timeout_occurred = True

                # Retransmitir exatamente o mesmo datagrama
                self.udp_socket.sendto(
                    data,
                    (self.broker_host, self.broker_data_port)
                )

                # Atualizar o instante da ultima transmissao
                self.pending[seq] = (data, now)

        # Se ocorreu um timeout e nao estamos em recuperacao
        if timeout_occurred and not self.recovery_pending:
        
            # Guardar as publicacoes que pertencem a este episodio
            self.recovery_pending = set(self.pending)

            # Reduzir o limiar para metade da janela atual
            self.ssthresh = max(2.0, self.cwnd / 2.0)

            # Reiniciar o Slow Start
            self.cwnd = 1.0

    def wait_with_reliability(self, seconds, stop_when_confirmed=False, log_file=None):

        # Calcular o instante em que termina a espera
        end_time = time.monotonic() + seconds

        while time.monotonic() < end_time:

            # Verificar se chegaram ACKs do Broker
            self.receive_acks()

            # Retransmitir publicacoes ainda nao confirmadas
            self.retransmit_pending()

            # Enviar publicacoes da fila se existir espaco na janela
            if log_file is not None:
                self.send_queued(log_file)

            # Durante o drain, terminar se tudo estiver confirmado
            # e nao existirem publicacoes por enviar
            if stop_when_confirmed and not self.pending and not self.queued:
                break

            # Esperar um pouco sem bloquear durante muito tempo
            remaining = end_time - time.monotonic()

            if remaining > 0:

                # Intervalo maximo entre verificacoes
                sleep_time = min(0.05, remaining)

                # Acordar mais cedo se houver uma publicacao pronta a enviar
                if (
                    log_file is not None
                    and self.queued
                    and self.window_has_space()
                ):
                    until_next_send = self.next_send_at - time.monotonic()

                    sleep_time = min(
                        sleep_time,
                        max(0.001, until_next_send)
                    )

                time.sleep(sleep_time)

        # Processar ACKs que chegaram no final da espera
        self.receive_acks()

        # Verificar novamente se podemos enviar publicacoes
        if log_file is not None:
            self.send_queued(log_file)

    def window_has_space(self):

        # Calcular quantas posicoes da janela estao ocupadas
        # Inclui publicacoes confirmadas fora de ordem
        occupied = (
            self.seq - self.send_base + 1
        ) % eventcast.MAX_UINT32

        # Verificar se existe espaco na janela de congestao
        return occupied < max(1, int(self.cwnd))

    def send_queued(self, log_file):

        # Enviar publicacoes enquanto existir espaco na janela
        while self.queued and self.window_has_space():

            # Verificar se ja podemos enviar outra publicacao
            now = time.monotonic()

            if now < self.next_send_at:
                break

            # Retirar a publicacao mais antiga da fila
            topic, qos, payload, interval = self.queued.popleft()

            # Enviar a publicacao e guardar em pending
            self.publish(topic, qos, payload, log_file)

            # Definir o instante do proximo envio permitido
            self.next_send_at = time.monotonic() + interval

        # Coordena o funcionamento do publisher
    def run(self):
        try:
            # Estabelecer sessão TCP com o Broker
            self.connect()

            # Esperar start_after segundos após a sessão
            self.wait_with_reliability(self.start_after)

            # Abrir o ficheiro de log
            with open(self.log_path, "w", encoding="utf-8") as log_file:

                # Percorrer os fluxos definidos na configuração
                for flow in self.publications:
                    topic = flow["topic"]
                    qos = flow["qos"]
                    count = flow["count"]
                    rate = flow["rate"]

                    # Intervalo entre publicações
                    interval = 1.0 / rate

                    # Gerar count publicações
                    for i in range(count):

                        # Gerar conteúdo sintético
                        payload = f"reading={i}".encode("utf-8")

                        
                        # Guardar tambem o intervalo de envio deste fluxo
                        self.queued.append((topic, qos, payload, interval))
                        # Enviar publicacoes se existir espaco na janela
                        self.send_queued(log_file)

                        # Verificar ACKs e retransmitir enquanto aguardamos
                        # pela proxima publicacao
                        if i < count - 1:
                            self.wait_with_reliability(
                                interval,
                                log_file=log_file
                            )

                # Tentar enviar todas as publicacoes que ficaram na fila
                # sem ficar bloqueado indefinidamente

                # Tempo maximo de inatividade sem conseguir enviar
                max_idle = max(10.0, 3 * self.retry_interval)

                # Guardar o ultimo progresso no envio
                last_progress = time.monotonic()
                last_sent_id = self.message_id

                while self.queued:

                    # Continuar a processar ACKs, retransmissoes
                    # e publicacoes que aguardam envio
                    self.wait_with_reliability(
                        0.05,
                        log_file=log_file
                    )

                    # Verificar se foi enviada uma nova publicacao
                    if self.message_id != last_sent_id:

                        # Atualizar o progresso
                        last_sent_id = self.message_id
                        last_progress = time.monotonic()

                    # Verificar se ficamos demasiado tempo sem enviar
                    elif time.monotonic() - max(
                        last_progress,
                        self.next_send_at
                    ) >= max_idle:

                        raise TimeoutError(
                            "Publisher sem progresso no envio da fila"
                        )

                # Apos a ultima publicacao enviada, respeitar o prazo do drain
                if self.last_publish_at is not None:
                
                    # Calcular o instante limite das retransmissoes
                    drain_deadline = self.last_publish_at + self.drain

                    # Calcular quanto tempo ainda resta
                    remaining = max(
                        0.0,
                        drain_deadline - time.monotonic()
                    )

                    # Continuar a receber ACKs e retransmitir ate ao prazo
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