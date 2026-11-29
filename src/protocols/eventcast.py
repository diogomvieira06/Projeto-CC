# Definir e codificar/descodificar cabecalhos binarios de publicacoes e confirmacoes em datagramas UDP, com validacao de campos e comprimentos.
# Transportar topico, garantia e identificadores: distinguir a publicacao de ponta a ponta da transmissao local entre vizinhos; manter o conteudo opaco.

#PLANO DE DADOS (UDP)

"""
Faz a traducao entre uma publicacao em Python e os bytes q viajaram por UDP
"""

"""
Cada datagrama tem um cabecalho fixo de 18 bytes:
version (1) | type (1) | qos (1) | topic_len (1) | session_id (4)
| seq (4) | message_id (4) | payload_len (2) | topic | payload 

O seq identifica uma transmissao entre 2 vizinhos, cada emissor usa o seu
O message_id identifica a publicacao de ponta a ponta e nunca é alterado
"""


import struct 
from dataclasses import dataclass

# MTU Ethernet (1500) - cabecalho IP (20) - cabecalho UDP (8)
MAX_DATAGRAM_SIZE = 1472 
MAX_TOPIC_SIZE = 255
MAX_UINT32 = 0xFFFFFFFF
VERSION = 1
TYPE_PUBLISH = 1
TYPE_ACK = 2
_ACK_HEADER = struct.Struct("!BBII")
ACK_HEADER_SIZE = _ACK_HEADER.size
 
_HEADER = struct.Struct("!BBBBIIIH") # cabecalho binario
HEADER_SIZE = _HEADER.size # 18 bytes
 
 
class ProtocolError(Exception):
    """O datagrama nao respeita o protocolo; o recetor deve descarta-lo."""
 
@dataclass(frozen = True)
# Representa uma publicacao a enviar ou recebida
class Publish:
    session_id: int
    seq: int # nr da sequencia local entre vizinhos. Serve para saber a q mensagem se refere
    message_id: int
    qos: int ## neste caso é 1 ou 2, quality of service
    topic: str # de q assunto é a publicacao
    payload: bytes = b"" # payload vazio por defeito, para permitir publicacoes sem conteudo

@dataclass(frozen=True)
class Ack:
    session_id: int
    seq: int

def next_seq(seq: int) -> int:
    """Numero de sequencia seguinte, voltando a 0 depois de 2^32 - 1."""
    return (seq + 1) & MAX_UINT32
 
 
def format_message_id(message_id: int) -> str:
    """Texto do message_id a escrever nos registos do publicador e subscritor."""
    return str(message_id)
 
 
def _check_uint32(name: str, value: int) -> None:
    if not 0 <= value <= MAX_UINT32:
        raise ProtocolError(f"{name} fora do intervalo: {value}")
 

#codifica publicacoes em datagramas UDP 
def encode_publish(message: Publish) -> bytes:
    """Transforma uma publicacao no datagrama a passar a socket.sendto()."""
    if message.qos not in (1, 2):
        raise ProtocolError(f"qos invalido: {message.qos}")
    _check_uint32("session_id", message.session_id)
    _check_uint32("seq", message.seq)
    _check_uint32("message_id", message.message_id)
    topic = message.topic.encode("utf-8")
    if not 1 <= len(topic) <= MAX_TOPIC_SIZE:
        raise ProtocolError(f"topico com tamanho invalido: {len(topic)} bytes")
    size = HEADER_SIZE + len(topic) + len(message.payload)
    if size > MAX_DATAGRAM_SIZE:
        raise ProtocolError(f"datagrama demasiado grande: {size} bytes")
    header = _HEADER.pack(
        VERSION,
        TYPE_PUBLISH,
        message.qos,
        len(topic),
        message.session_id,
        message.seq,
        message.message_id,
        len(message.payload),
    )
    return header + topic + message.payload
 
 # decodifica publicacoes em datagramas UDP
def decode_publish(datagram: bytes) -> Publish:
    """Interpreta um datagrama; levanta ProtocolError se estiver invalido."""
    if len(datagram) < HEADER_SIZE:
        raise ProtocolError(f"cabecalho truncado: {len(datagram)} bytes")
    version, msg_type, qos, topic_len, session_id, seq, message_id, payload_len = (
        _HEADER.unpack_from(datagram)
    )
    if version != VERSION:
        raise ProtocolError(f"versao desconhecida: {version}")
    if msg_type != TYPE_PUBLISH:
        raise ProtocolError(f"tipo de mensagem desconhecido: {msg_type}")
    if qos not in (1, 2):
        raise ProtocolError(f"qos invalido: {qos}")
    if topic_len == 0:
        raise ProtocolError("topico vazio")
    expected = HEADER_SIZE + topic_len + payload_len
    if len(datagram) != expected:
        raise ProtocolError(
            f"comprimento inconsistente: {len(datagram)} bytes, esperados {expected}"
        )
    topic_end = HEADER_SIZE + topic_len
    try:
        topic = datagram[HEADER_SIZE:topic_end].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("topico nao e UTF-8 valido") from exc
    return Publish(session_id, seq, message_id, qos, topic, bytes(datagram[topic_end:]))


def encode_ack(message: Ack) -> bytes:
    """Transforma um ACK num datagrama UDP."""

    _check_uint32("session_id", message.session_id)
    _check_uint32("seq", message.seq)

    return _ACK_HEADER.pack(
        VERSION,
        TYPE_ACK,
        message.session_id,
        message.seq
    )

def decode_ack(datagram: bytes) -> Ack:
    """Interpreta um ACK recebido por UDP."""

    if len(datagram) != ACK_HEADER_SIZE:
        raise ProtocolError("ACK com tamanho invalido")

    version, msg_type, session_id, seq = _ACK_HEADER.unpack(datagram)

    if version != VERSION:
        raise ProtocolError("Versao de ACK invalida")

    if msg_type != TYPE_ACK:
        raise ProtocolError("Tipo de mensagem invalido")

    return Ack(session_id, seq)