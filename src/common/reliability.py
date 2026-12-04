# Implementar confirmacoes, temporizadores e retransmissoes UDP, com estado independente por destinatario e tratamento da volta dos numeros de sequencia.
# Implementar detecao de duplicados para G2, sem eliminar entregas repetidas em G1; escolher e justificar o mecanismo de fiabilidade (secs. 4 e 6).

"""
Janela de envio fiavel, usada por cada emissor de publicacoes EventCast:
o publicador (para o broker) e o broker (uma janela por subscritor).

Mecanismo: selective repeat com janela de congestao ao estilo do TCP Reno.
  - Cada publicacao enviada fica pendente ate chegar o ACK do seu seq.
  - So pode haver, no maximo, cwnd seqs entre o mais antigo por confirmar
    (send_base) e o ultimo enviado.
  - Slow start: cwnd += 1 por ACK (duplica a cada RTT), ate ssthresh.
  - Congestion avoidance: cwnd += 1/cwnd por ACK (+1 por RTT).
  - Fast retransmit: uma publicacao que ja viu 3 ACK de publicacoes enviadas
    depois dela e dada como perdida e retransmitida logo (com poucas em voo,
    basta menos: early retransmit); fast recovery: ssthresh = cwnd/2 e cwnd = ssthresh.
  - Timeout (retry_interval sem ACK): retransmite; ssthresh = cwnd/2 e cwnd = 1.
    O retry_interval e calculado a partir do RTT medido (Jacobson/Karels, como
    no TCP), entre 0,2 s e 1 s, e duplica depois de cada timeout (backoff).
  - Cada episodio de perdas reduz a janela uma so vez.

A janela nao usa sockets nem o relogio: quem a usa passa o instante atual
(now) e faz os envios. Isso permite usa-la em qualquer emissor e testa-la sem rede.
"""

from collections import deque
from dataclasses import replace
from protocols import eventcast

SEQ_MODULO = eventcast.MAX_UINT32 + 1 # numeros de sequencia vao de 0 a 2^32 - 1
DUPLICATE_ACK_THRESHOLD = 3 # ACK posteriores para dar uma publicacao como perdida

# Distancia maxima entre o seq mais antigo por confirmar e o ultimo enviado
# (muito abaixo de 2^31, para a comparacao de seqs depois da volta continuar correta)
MAX_SPAN = 1024


class SendWindow:
    def __init__(self, retry_interval = 0.5, min_retry_interval=0.05, initial_ssthresh = 8.0, max_window = 32):
        # Tempo sem ACK ate retransmitir (timeout). Comeca em retry_interval (0,5 s) e depois
        # e calculado a partir do RTT medido (Jacobson/Karels), entre min_retry_interval (0,05 s,
        # ~25x o RTT do CORE) e retry_interval (0,5 s: garante >= 10 tentativas dentro do
        # evict_after de 5 s, para uma rede com muitas perdas nao parecer um subscritor parado)
        
        self.retry_interval = retry_interval
        self.min_retry_interval = min_retry_interval
        self.max_retry_interval = retry_interval
        self.srtt = None # RTT medio estimado
        self.rttvar = None # variacao do RTT
        
        #janela de congestao: quantos seqs podem estar "em voo"
        self.cwnd = 1.0
        
        #limiar entre slow start e congestion avoidance
        self.ssthresh = initial_ssthresh
        
        #tamanho maximo da janela
        self.max_window = max_window
        
        #ultimo seq atribuido (o primeiro envio usa o 1)
        self.seq = 0
        
        
        #seq mais antigo ainda por confirmar: inicio da janela
        self.send_base = 1
        
        #publicacoes a espera de espaco na janela
        self.queue = deque()
        
        # Publicacoes enviadas e por confirmar:
        # seq -> [datagrama, instante do ultimo envio, ACK posteriores recebidos,
        #         instante do primeiro envio, ja foi retransmitida?]
        self.pending = {}

        # Seqs confirmados a frente do send_base (ACK fora de ordem)
        self.acked = set()
        
        # Seqs dados como perdidos por fast retransmit, a retransmitir ja
        self.fast_retransmit = []

        # Seqs pendentes quando a janela foi reduzida pela ultima vez;
        # enquanto houver algum, nao se volta a reduzir (um corte por episodio)
        self.recovery = set()
        
        # --- Consultas ---

    #permite saber se um seq é "anterior" a outro, mesmo depois da volta
    def _distance(self, seq):
        """Posicao de um seq na janela, a contar do send_base (trata a volta dos seqs)."""
        return (seq - self.send_base) % SEQ_MODULO

    #quantas posicoes da janela estao ocupadas, do send_base até ao ultimo enviado
    def occupied(self):
        """Quantos seqs vao do send_base ao ultimo enviado."""
        return (self.seq - self.send_base + 1) % SEQ_MODULO

    #ha espaco se houver menos publicacoes por confirmar (em voo) do que a cwnd.
    #conta-se o que esta em voo, nao o intervalo de seqs: assim uma publicacao perdida
    #nao impede as seguintes de sair enquanto espera pela retransmissao
    def has_space(self):
        return (len(self.pending) < max(1, int(self.cwnd))
                and self.occupied() < MAX_SPAN)


    def has_pending(self):
        """Ha publicacoes enviadas e ainda por confirmar."""
        return bool(self.pending)

    def is_idle(self):
        """Nada na fila e nada por confirmar."""
        return not self.queue and not self.pending

    #quando expira o proximo temporizador. o broker vai usa-lo no select, para acordar o tempo
    def next_deadline(self):
        """Instante em que expira o proximo temporizador (None se nao houver)."""
        if self.fast_retransmit:
            return 0.0
        if not self.pending:
            return None
        return min(entry[1] for entry in self.pending.values()) + self.retry_interval

    # --- Envio ---

    def enqueue(self, message):
        """Acrescenta uma publicacao (eventcast.Publish) a fila; o seq e atribuido no envio."""
        self.queue.append(message)

    def ready_to_send(self, now):
        """Atribui seq as publicacoes da fila que cabem na janela.
        A cada uma da o proximo seq, codifica-a e guarda-a em pending

        Devolve uma lista de (publicacao com o seq, datagrama) para enviar pela primeira vez.
        """
        ready = []
        while self.queue and self.has_space():
            self.seq = eventcast.next_seq(self.seq)
            message = replace(self.queue.popleft(), seq=self.seq)
            datagram = eventcast.encode_publish(message)
            self.pending[self.seq] = [datagram, now, 0, now, False]
            ready.append((message, datagram))
        return ready



    # --- Confirmacoes ---

    def on_ack(self, seq, now):
        """Trata o ACK de um seq; devolve True se confirmou uma publicacao pendente."""
        if seq not in self.pending:
            return False  # ACK repetido ou desconhecido: nao altera nada

        # Medir o RTT, so com publicacoes nunca retransmitidas (algoritmo de Karn):
        # numa retransmitida nao se sabe a que envio corresponde o ACK
        entry = self.pending[seq]
        if not entry[4]:
            self._update_rtt(now - entry[3])

        # Fast retransmit: este ACK e "posterior" a todas as pendentes enviadas antes.
        # Com poucas publicacoes em voo nunca chegariam 3 ACK posteriores; por isso,
        # o limiar desce para (em voo - 1), com minimo 1 (early retransmit).
        threshold = min(DUPLICATE_ACK_THRESHOLD, max(1, self.occupied() - 1))
        position = self._distance(seq)
        
        for other, other_entry in self.pending.items():
            if other != seq and self._distance(other) < position:
                other_entry[2] += 1
                if other_entry[2] == threshold:
                    self.fast_retransmit.append(other)
                    self._reduce(to_one=False)


        # Confirmar e deslizar a janela
        #retira de pending, junta a acked e, quando o send_base estiver confirmado, avanca-o
        del self.pending[seq]
        self.recovery.discard(seq)
        self.acked.add(seq)
        while self.send_base in self.acked:
            self.acked.remove(self.send_base)
            self.send_base = eventcast.next_seq(self.send_base)

        # Fazer crescer a janela
        #+1 no slow sart, +1 / cwnd no congestion avoidance, nunca acima de max_window
        if self.cwnd < self.ssthresh:
            self.cwnd += 1.0               # slow start
        else:
            self.cwnd += 1.0 / self.cwnd   # congestion avoidance
        self.cwnd = min(self.cwnd, float(self.max_window))
        return True



    # --- Retransmissoes ---

    #as do fast retansmit, marcadas no on_ack. Se entretanto foram confirmadas, ignora-as
    #as q deram timeout: sem ACK ha mais de retry_interval
    #Cada uma fica marcada como retransmitida (para o Karn), com o contador a 0 e o momento do envio atualizado. 
    #Se houve algum timeout, a janela vai para 1, e o retry_interval duplica (backoff): 
    # se não houve resposta, a rede pode estar mal, e convém esperar mais antes de tentar outra vez.
    def due_retransmissions(self, now):
        """Devolve os datagramas a retransmitir agora: fast retransmit e timeouts."""
        due = []

        for seq in self.fast_retransmit:
            entry = self.pending.get(seq)
            if entry is not None:  # pode ter sido confirmada entretanto
                entry[1] = now
                entry[2] = 0
                entry[4] = True
                due.append(entry[0])
        self.fast_retransmit = []

        timed_out = False
        for entry in self.pending.values():
            if now - entry[1] >= self.retry_interval:
                entry[1] = now
                entry[2] = 0
                entry[4] = True
                due.append(entry[0])
                timed_out = True

        if timed_out:
            self._reduce(to_one=True)
            # Backoff: depois de um timeout, o temporizador duplica (ate ao maximo)
            self.retry_interval = min(self.max_retry_interval, self.retry_interval * 2)

        return due

    #formula dos slides: 
    #SRTT = 7/8 · SRTT + 1/8 · amostra: a média do RTT, que muda devagar
    #RTTVAR = 3/4 · RTTVAR + 1/4 · |SRTT − amostra|: quanto o RTT costuma variar
    #timeout = SRTT + 4 · RTTVAR: a média, mais uma margem para a variação
    #limitado entre 0,05s (para n retransmitir por um atraso pontual) e 0,5s (o valor antigo, q é o maximo)
    def _update_rtt(self, sample):
        """Atualiza o RTT estimado e o temporizador com uma nova medicao."""
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - sample)
            self.srtt = 0.875 * self.srtt + 0.125 * sample
        timeout = self.srtt + 4 * self.rttvar
        self.retry_interval = min(self.max_retry_interval, max(self.min_retry_interval, timeout))

    #se varias publicacoes se perderem seguidas, todas sao do mesmo "episodio" de congestao, e a janela so deve ser cortada 1 vez
    #o recovery guarda as publicacoes pendentes no momento do corte
    #enquanto algumas delas estiver por confirmar, nao ha novo corte
    def _reduce(self, to_one):
        """Reduz a janela depois de uma perda, uma so vez por episodio."""
        if self.recovery:
            return
        self.ssthresh = max(2.0, self.cwnd / 2.0)
        self.cwnd = 1.0 if to_one else self.ssthresh
        self.recovery = set(self.pending)