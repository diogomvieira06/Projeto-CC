"""Testes dos protocolos. Correr na raiz: python3 -m unittest discover -s tests -v"""

#SubControl e EventCast: construir e ler cada mensagem, bytes exatos dos cabecalhos, mendagens partidas ou juntas na stram TCP, datagramas truncados

import socket
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from protocols import eventcast as ec  # noqa: E402
from protocols import subcontrol as sc  # noqa: E402

SAMPLE_MESSAGES = [
    sc.Hello(sc.ROLE_SUBSCRIBER, 40000, "sub1"),
    sc.Welcome(7, 7311),
    sc.Subscribe(2, "north/station7/*"),
    sc.SubAck(),
    sc.Unsubscribe("north/*"),
    sc.UnsubAck(sc.STATUS_ERROR),
    sc.Bye(),
]


class SubControlTests(unittest.TestCase):
    def test_every_message_round_trips(self):
        for message in SAMPLE_MESSAGES:
            with self.subTest(message=message):
                self.assertEqual(sc.FrameReader().feed(sc.encode(message)), [message])

    def test_exact_bytes_of_welcome(self):
        self.assertEqual(
            sc.encode(sc.Welcome(7, 7311)),
            bytes([1, 2, 0, 6, 0, 0, 0, 7, 0x1C, 0x8F]),
        )

    def test_message_received_one_byte_at_a_time(self):
        reader = sc.FrameReader()
        frame = sc.encode(SAMPLE_MESSAGES[0])
        for byte in frame[:-1]:
            self.assertEqual(reader.feed(bytes([byte])), [])
        self.assertEqual(reader.feed(frame[-1:]), [SAMPLE_MESSAGES[0]])
        self.assertEqual(reader.pending_bytes, 0)

    def test_many_messages_in_a_single_read(self):
        stream = b"".join(sc.encode(message) for message in SAMPLE_MESSAGES)
        self.assertEqual(sc.FrameReader().feed(stream), SAMPLE_MESSAGES)

    def test_partial_message_stays_pending(self):
        reader = sc.FrameReader()
        frame = sc.encode(sc.Bye()) + sc.encode(sc.SubAck())
        self.assertEqual(reader.feed(frame[:-1]), [sc.Bye()])
        self.assertEqual(reader.pending_bytes, sc.HEADER_SIZE)

    def test_invalid_frames_are_rejected(self):
        invalid = {
            "versao": bytes([9, sc.TYPE_BYE, 0, 0]),
            "tipo": bytes([1, 99, 0, 0]),
            "bye com corpo": bytes([1, sc.TYPE_BYE, 0, 1, 0]),
            "welcome curto": bytes([1, sc.TYPE_WELCOME, 0, 1, 0]),
            "subscribe vazio": bytes([1, sc.TYPE_SUBSCRIBE, 0, 0]),
            "qos": bytes([1, sc.TYPE_SUBSCRIBE, 0, 3, 3, 1, 97]),
            "porta zero": bytes([1, sc.TYPE_WELCOME, 0, 6, 0, 0, 0, 1, 0, 0]),
            "texto": bytes([1, sc.TYPE_UNSUBSCRIBE, 0, 2, 1, 0xFF]),
        }
        for name, frame in invalid.items():
            with self.subTest(name), self.assertRaises(sc.ProtocolError):
                sc.FrameReader().feed(frame)

    def test_tcp_socket_with_split_writes(self):
        left, right = socket.socketpair()
        with left, right:
            stream = b"".join(sc.encode(message) for message in SAMPLE_MESSAGES)
            left.sendall(stream[:5])
            reader = sc.FrameReader()
            received = reader.feed(right.recv(4096))
            left.sendall(stream[5:])
            while len(received) < len(SAMPLE_MESSAGES):
                received += reader.feed(right.recv(4096))
        self.assertEqual(received, SAMPLE_MESSAGES)


class EventCastTests(unittest.TestCase):
    def setUp(self):
        self.message = ec.Publish(3, 41, 1000, 2, "north/station7/humidity", b"21.5")

    def test_round_trip(self):
        self.assertEqual(ec.decode_publish(ec.encode_publish(self.message)), self.message)

    def test_exact_header(self):
        datagram = ec.encode_publish(ec.Publish(1, 2, 3, 1, "a/b/c", b"xy"))
        self.assertEqual(
            datagram,
            bytes([1, 1, 1, 5, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 2]) + b"a/b/cxy",
        )

    def test_all_truncations_are_rejected(self):
        datagram = ec.encode_publish(self.message)
        for size in range(len(datagram)):
            with self.subTest(size=size), self.assertRaises(ec.ProtocolError):
                ec.decode_publish(datagram[:size])

    def test_extra_bytes_are_rejected(self):
        with self.assertRaises(ec.ProtocolError):
            ec.decode_publish(ec.encode_publish(self.message) + b"x")

    def test_invalid_header_fields_are_rejected(self):
        datagram = ec.encode_publish(self.message)
        for index, value in ((0, 9), (1, 9), (2, 3), (3, 0)):
            corrupted = bytearray(datagram)
            corrupted[index] = value
            with self.subTest(index=index), self.assertRaises(ec.ProtocolError):
                ec.decode_publish(bytes(corrupted))

    def test_size_limit_uses_the_whole_datagram(self):
        room = ec.MAX_DATAGRAM_SIZE - ec.HEADER_SIZE - 5
        ec.encode_publish(ec.Publish(1, 1, 1, 1, "a/b/c", b"x" * room))
        with self.assertRaises(ec.ProtocolError):
            ec.encode_publish(ec.Publish(1, 1, 1, 1, "a/b/c", b"x" * (room + 1)))

    def test_sequence_number_wraps(self):
        self.assertEqual(ec.next_seq(ec.MAX_UINT32), 0)
        self.assertEqual(ec.next_seq(41), 42)

    def test_message_id_text(self):
        self.assertEqual(ec.format_message_id(1000), "1000")

    def test_udp_socket(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
            receiver.bind(("127.0.0.1", 0))
            receiver.settimeout(2)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
                sender.sendto(ec.encode_publish(self.message), receiver.getsockname())
                datagram, _ = receiver.recvfrom(ec.MAX_DATAGRAM_SIZE)
        self.assertEqual(ec.decode_publish(datagram), self.message)


if __name__ == "__main__":
    unittest.main()
