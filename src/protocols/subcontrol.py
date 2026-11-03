# Definir e codificar/descodificar cabecalhos binarios de sessao, identificacao, portas de dados, subscricao, cancelamento e controlo entre brokers.
# Delimitar mensagens na stream TCP e tratar leituras parciais, mensagens concatenadas e cabecalhos invalidos, sem serializadores de cabecalhos (sec. 3).

"""SubControl: plano de controlo, sobre TCP.
 
Cada mensagem e uma frame com um cabecalho fixo de 4 bytes, em network byte
order, seguido de um corpo cujo tamanho vem no campo length:
 
    version (1) | type (1) | length (2) | corpo (length bytes)
 
O TCP entrega uma stream de bytes, por isso uma leitura pode trazer meia
mensagem ou varias. E o FrameReader que trata de separar as mensagens.
"""

from __future__ import annotations
import struct 
from dataclasses import dataclass
from typing import List, Union

VERSION = 1
MAX_BODY_SIZE = 65535
MAX_TEXT_SIZE = 255


_HEADER = struct.Struct("!BBH")
_HELLO_FIXED = struct.Struct("!BHB")  # role, data_port, id_len
_WELCOME = struct.Struct("!IH")  # session_id, data_port
_SUBSCRIBE_FIXED = struct.Struct("!BB")  # qos, filter_len
_STATUS = struct.Struct("!B")
_TEXT_LEN = struct.Struct("!B")
 
HEADER_SIZE = _HEADER.size
 
# Tipos de mensagem
TYPE_HELLO = 1
TYPE_WELCOME = 2
TYPE_SUBSCRIBE = 3
TYPE_SUBACK = 4
TYPE_UNSUBSCRIBE = 5
TYPE_UNSUBACK = 6
TYPE_BYE = 7
 
# Papeis anunciados no HELLO
ROLE_PUBLISHER = 1
ROLE_SUBSCRIBER = 2
ROLE_BROKER = 3
_ROLES = (ROLE_PUBLISHER, ROLE_SUBSCRIBER, ROLE_BROKER)
 
# Estados devolvidos em SUBACK e UNSUBACK
STATUS_OK = 0
STATUS_ERROR = 1


class ProtocolError(Exception):
    """A mensagem nao respeita o protocolo; a sessao deve ser fechada."""

@dataclass(frozen = True)
class Hello:
    """Cliente -> broker: abre a sessao e indica a porta UDP do cliente"""

    role: int
    data_port: int
    client_id: str

@dataclass(frozen=True)
class Welcome:
    """Broker -> cliente: confirma a sessao e indica a porta UDP do broker."""
 
    session_id: int
    data_port: int
 
 
@dataclass(frozen=True)
class Subscribe:
    qos: int
    topic_filter: str
 
 
@dataclass(frozen=True)
class SubAck:
    status: int = STATUS_OK
 
 
@dataclass(frozen=True)
class Unsubscribe:
    topic_filter: str
 
 
@dataclass(frozen=True)
class UnsubAck:
    status: int = STATUS_OK
 
 
@dataclass(frozen=True)
class Bye:
    """Terminacao ordenada da sessao."""
 
# Mensagem que pode ser enviada ou recebida com o tipo correto, para ser codificada ou descodificada
Message = Union[Hello, Welcome, Subscribe, SubAck, Unsubscribe, UnsubAck, Bye]
 
 
def _check_port(port: int) -> None:
    if not 1 <= port <= 65535:
        raise ProtocolError(f"porta invalida: {port}")
 
 
def _check_qos(qos: int) -> None:
    if qos not in (1, 2):
        raise ProtocolError(f"qos invalido: {qos}")
 
 
def _encode_text(text: str) -> bytes:
    raw = text.encode("utf-8")
    if not 1 <= len(raw) <= MAX_TEXT_SIZE:
        raise ProtocolError(f"texto com tamanho invalido: {len(raw)} bytes")
    return raw
 
 
def _decode_text(raw: bytes) -> str:
    if not 1 <= len(raw) <= MAX_TEXT_SIZE:
        raise ProtocolError(f"texto com tamanho invalido: {len(raw)} bytes")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("texto nao e UTF-8 valido") from exc
 
 
def _frame(msg_type: int, body: bytes = b"") -> bytes:
    if len(body) > MAX_BODY_SIZE:
        raise ProtocolError(f"corpo demasiado grande: {len(body)} bytes")
    return _HEADER.pack(VERSION, msg_type, len(body)) + body
 
 
def encode(message: Message) -> bytes:
    """Transforma uma mensagem na frame a passar a socket.sendall()."""
    if isinstance(message, Hello):
        if message.role not in _ROLES:
            raise ProtocolError(f"papel invalido: {message.role}")
        _check_port(message.data_port)
        client_id = _encode_text(message.client_id)
        fixed = _HELLO_FIXED.pack(message.role, message.data_port, len(client_id))
        return _frame(TYPE_HELLO, fixed + client_id)
    if isinstance(message, Welcome):
        if not 0 <= message.session_id <= 0xFFFFFFFF:
            raise ProtocolError(f"session_id invalido: {message.session_id}")
        _check_port(message.data_port)
        return _frame(TYPE_WELCOME, _WELCOME.pack(message.session_id, message.data_port))
    if isinstance(message, Subscribe):
        _check_qos(message.qos)
        topic_filter = _encode_text(message.topic_filter)
        fixed = _SUBSCRIBE_FIXED.pack(message.qos, len(topic_filter))
        return _frame(TYPE_SUBSCRIBE, fixed + topic_filter)
    if isinstance(message, SubAck):
        return _frame(TYPE_SUBACK, _STATUS.pack(message.status))
    if isinstance(message, Unsubscribe):
        topic_filter = _encode_text(message.topic_filter)
        return _frame(TYPE_UNSUBSCRIBE, _TEXT_LEN.pack(len(topic_filter)) + topic_filter)
    if isinstance(message, UnsubAck):
        return _frame(TYPE_UNSUBACK, _STATUS.pack(message.status))
    if isinstance(message, Bye):
        return _frame(TYPE_BYE)
    raise ProtocolError(f"mensagem desconhecida: {message!r}")
 
 
def _decode_body(msg_type: int, body: bytes) -> Message:
    try:
        if msg_type == TYPE_HELLO:
            role, data_port, id_len = _HELLO_FIXED.unpack_from(body)
            if role not in _ROLES:
                raise ProtocolError(f"papel invalido: {role}")
            _check_port(data_port)
            if len(body) != _HELLO_FIXED.size + id_len:
                raise ProtocolError("HELLO com comprimento inconsistente")
            return Hello(role, data_port, _decode_text(body[_HELLO_FIXED.size:]))
        if msg_type == TYPE_WELCOME:
            if len(body) != _WELCOME.size:
                raise ProtocolError("WELCOME com comprimento invalido")
            session_id, data_port = _WELCOME.unpack(body)
            _check_port(data_port)
            return Welcome(session_id, data_port)
        if msg_type == TYPE_SUBSCRIBE:
            qos, filter_len = _SUBSCRIBE_FIXED.unpack_from(body)
            _check_qos(qos)
            if len(body) != _SUBSCRIBE_FIXED.size + filter_len:
                raise ProtocolError("SUBSCRIBE com comprimento inconsistente")
            return Subscribe(qos, _decode_text(body[_SUBSCRIBE_FIXED.size:]))
        if msg_type == TYPE_UNSUBSCRIBE:
            (filter_len,) = _TEXT_LEN.unpack_from(body)
            if len(body) != _TEXT_LEN.size + filter_len:
                raise ProtocolError("UNSUBSCRIBE com comprimento inconsistente")
            return Unsubscribe(_decode_text(body[_TEXT_LEN.size:]))
        if msg_type in (TYPE_SUBACK, TYPE_UNSUBACK):
            if len(body) != _STATUS.size:
                raise ProtocolError("confirmacao com comprimento invalido")
            (status,) = _STATUS.unpack(body)
            return SubAck(status) if msg_type == TYPE_SUBACK else UnsubAck(status)
        if msg_type == TYPE_BYE:
            if body:
                raise ProtocolError("BYE nao tem corpo")
            return Bye()
    except struct.error as exc:
        raise ProtocolError("corpo truncado") from exc
    raise ProtocolError(f"tipo de mensagem desconhecido: {msg_type}")
 
 
class FrameReader:
    """Separa as mensagens da stream TCP. Usar um por ligacao."""
 
    def __init__(self) -> None:
        self._buffer = bytearray()
 
    def feed(self, data: bytes) -> List[Message]:
        """Recebe os bytes de um recv() e devolve as mensagens ja completas."""
        self._buffer.extend(data)
        messages: List[Message] = []
        while len(self._buffer) >= HEADER_SIZE:
            version, msg_type, length = _HEADER.unpack_from(self._buffer)
            if version != VERSION:
                raise ProtocolError(f"versao desconhecida: {version}")
            end = HEADER_SIZE + length
            if len(self._buffer) < end:
                break
            body = bytes(self._buffer[HEADER_SIZE:end])
            del self._buffer[:end]
            messages.append(_decode_body(msg_type, body))
        return messages
 
    @property
    def pending_bytes(self) -> int:
        """Bytes de uma mensagem incompleta; ao fechar a ligacao deve ser 0."""
        return len(self._buffer)