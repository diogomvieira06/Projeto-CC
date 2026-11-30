# Testar a janela de envio (common/reliability.py) sem rede e sem tempo real:
# o instante "now" e passado a mao, por isso os testes podem "avancar o relogio".
# Correr na raiz do projeto: python3 -m unittest discover -s tests -v

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from common.reliability import SendWindow  # noqa: E402
from protocols import eventcast as ec  # noqa: E402


def publication(message_id):
    return ec.Publish(session_id=1, seq=0, message_id=message_id, qos=1,
                      topic="north/station7/temperature", payload=b"x")


def window_with(count, **options):
    window = SendWindow(**options)
    for message_id in range(1, count + 1):
        window.enqueue(publication(message_id))
    return window


def seqs(ready):
    return [message.seq for message, _datagram in ready]


class SendWindowTests(unittest.TestCase):

    def test_starts_with_one_message_in_flight(self):
        window = window_with(10)
        self.assertEqual(seqs(window.ready_to_send(0.0)), [1])
        self.assertEqual(window.ready_to_send(0.0), [])  # janela cheia

    def test_seq_is_set_in_the_datagram(self):
        window = window_with(1)
        message, datagram = window.ready_to_send(0.0)[0]
        self.assertEqual(ec.decode_publish(datagram), message)
        self.assertEqual(message.seq, 1)
        self.assertEqual(message.message_id, 1)  # o message_id nao muda

    def test_slow_start_doubles_each_round(self):
        window = window_with(100)
        sent = seqs(window.ready_to_send(0.0))
        sizes = [len(sent)]
        for _ in range(3):
            for seq in sent:
                window.on_ack(seq, 0.05)
            sent = seqs(window.ready_to_send(0.0))
            sizes.append(len(sent))
        self.assertEqual(sizes, [1, 2, 4, 8])
        self.assertEqual(window.cwnd, 8.0)

    def test_congestion_avoidance_grows_one_per_round(self):
        window = window_with(100, initial_ssthresh=4.0)
        window.cwnd = 4.0
        sent = seqs(window.ready_to_send(0.0))
        for seq in sent:
            window.on_ack(seq, 0.05)
        self.assertAlmostEqual(window.cwnd, 5.0, delta=0.1)

    def test_window_never_exceeds_maximum(self):
        window = window_with(500, max_window=8)
        for _ in range(20):
            for seq in seqs(window.ready_to_send(0.0)):
                window.on_ack(seq, 0.05)
        self.assertLessEqual(window.cwnd, 8.0)

    def test_out_of_order_ack_does_not_slide_the_window(self):
        window = window_with(10)
        window.cwnd = 3.0
        self.assertEqual(seqs(window.ready_to_send(0.0)), [1, 2, 3])
        window.on_ack(2, 0.05)
        window.on_ack(3, 0.05)
        self.assertEqual(window.send_base, 1)  # o 1 ainda nao foi confirmado
        window.on_ack(1, 0.05)
        self.assertEqual(window.send_base, 4)  # desliza de uma vez

    def test_repeated_ack_changes_nothing(self):
        window = window_with(2)
        window.ready_to_send(0.0)
        self.assertTrue(window.on_ack(1, 0.05))
        cwnd = window.cwnd
        self.assertFalse(window.on_ack(1, 0.05))
        self.assertEqual(window.cwnd, cwnd)

    def test_timeout_retransmits_and_resets_window(self):
        window = window_with(10, retry_interval=1.0)
        window.cwnd = 4.0
        datagrams = [d for _, d in window.ready_to_send(0.0)]
        self.assertEqual(window.due_retransmissions(0.5), [])  # ainda nao expirou
        self.assertEqual(window.due_retransmissions(1.0), datagrams)  # as mesmas, sem mudar nada
        self.assertEqual(window.cwnd, 1.0)
        self.assertEqual(window.ssthresh, 2.0)

    def test_three_later_acks_trigger_fast_retransmit(self):
        window = window_with(10)
        window.cwnd = 8.0
        sent = window.ready_to_send(0.0)  # seqs 1 a 8
        lost = sent[0][1]                 # o datagrama do seq 1 "perdeu-se"
        for seq in (2, 3, 4):
            window.on_ack(seq, 0.05)
        self.assertEqual(window.due_retransmissions(0.1), [lost])  # muito antes do timeout
        self.assertGreater(window.cwnd, 1.0)  # fast recovery: metade, nao 1
        self.assertLess(window.cwnd, 8.0)

    def test_one_reduction_per_loss_episode(self):
        window = window_with(20)
        window.cwnd = 8.0
        window.ready_to_send(0.0)         # seqs 1 a 8; perdem-se o 1 e o 2
        for seq in (3, 4, 5, 6):
            window.on_ack(seq, 0.05)
        window.due_retransmissions(0.1)
        self.assertAlmostEqual(window.ssthresh, 4.0, delta=0.6)  # cortada uma so vez

    def test_idle_and_pending(self):
        window = window_with(1)
        self.assertFalse(window.is_idle())       # na fila
        window.ready_to_send(0.0)
        self.assertTrue(window.has_pending())    # em voo
        window.on_ack(1, 0.05)
        self.assertTrue(window.is_idle())

    def test_next_deadline(self):
        window = window_with(1, retry_interval=1.0)
        self.assertIsNone(window.next_deadline())
        window.ready_to_send(5.0)
        self.assertEqual(window.next_deadline(), 6.0)

    def test_sequence_numbers_wrap_around(self):
        window = window_with(4)
        window.seq = ec.MAX_UINT32 - 1
        window.send_base = ec.MAX_UINT32
        window.cwnd = 4.0
        self.assertEqual(seqs(window.ready_to_send(0.0)), [ec.MAX_UINT32, 0, 1, 2])
        for seq in (ec.MAX_UINT32, 0, 1, 2):
            window.on_ack(seq, 0.05)
        self.assertEqual(window.send_base, 3)
        self.assertTrue(window.is_idle())

    def test_rtt_estimate_sets_the_timeout(self):
        window = window_with(2, retry_interval=1.0, min_retry_interval=0.2)
        window.ready_to_send(0.0)
        window.on_ack(1, 0.05)                    # RTT de 50 ms
        self.assertAlmostEqual(window.srtt, 0.05)
        self.assertEqual(window.retry_interval, 0.2)  # SRTT + 4*RTTVAR = 0,15 -> minimo 0,2
        window.ready_to_send(1.0)
        window.on_ack(2, 1.9)                     # RTT de 900 ms
        self.assertEqual(window.retry_interval, 1.0)  # limitado ao maximo

    def test_retransmitted_messages_are_not_used_to_measure_rtt(self):
        window = window_with(1, retry_interval=1.0)
        window.ready_to_send(0.0)
        window.due_retransmissions(1.0)           # timeout: retransmitida
        window.on_ack(1, 1.01)                    # nao se sabe a que envio corresponde (Karn)
        self.assertIsNone(window.srtt)

    def test_lossy_channel_delivers_everything(self):
        """Simulacao: 200 publicacoes geradas a 10/s, 20% de perdas nos dados e nos ACK."""
        import random
        rng = random.Random(7)
        window = SendWindow()
        delivered = set()
        in_network = []  # (instante de chegada do ACK, seq)
        generated, now, step = 0, 0.0, 0.005
        while (generated < 200 or not window.is_idle()) and now < 120:
            while generated < 200 and generated / 10 <= now:
                generated += 1
                window.enqueue(publication(generated))
            outgoing = [m.seq for m, _ in window.ready_to_send(now)]
            outgoing += [ec.decode_publish(d).seq for d in window.due_retransmissions(now)]
            for seq in outgoing:
                if rng.random() >= 0.2:                 # o dado chegou
                    delivered.add(seq)
                    if rng.random() >= 0.2:             # o ACK chegou (RTT de 5 ms)
                        in_network.append((now + 0.005, seq))
            now += step
            for _arrival, seq in [x for x in in_network if x[0] <= now]:
                window.on_ack(seq, now)
            in_network = [x for x in in_network if x[0] > now]
        self.assertTrue(window.is_idle())
        self.assertEqual(delivered, set(range(1, 201)))
        # A geracao demora 20 s. Com 20% de perdas em cada sentido (36% das tentativas falham),
        # tudo fica confirmado, em media, aos ~28 s (pior caso observado: ~41 s), bem antes
        # dos 60 s de duration do subscritor nos testes da fase 2
        self.assertLess(now, 45)

    def test_lost_message_does_not_block_new_ones(self):
        # A janela limita as publicacoes em voo (por confirmar), nao o intervalo de seqs:
        # enquanto a 1 espera pela retransmissao, as confirmadas libertam lugar para novas
        window = window_with(10)
        window.cwnd = 2.0
        self.assertEqual(seqs(window.ready_to_send(0.0)), [1, 2])  # a 1 "perdeu-se"
        window.on_ack(2, 0.05)
        self.assertEqual(window.send_base, 1)                       # a janela nao deslizou
        self.assertTrue(window.has_pending())
        self.assertNotEqual(window.ready_to_send(0.05), [])         # mas sai uma nova

if __name__ == "__main__":
    unittest.main()
