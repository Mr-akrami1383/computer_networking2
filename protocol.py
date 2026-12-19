
import struct

HEADER_FORMAT = "!IIBIHH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

SYN = 0x01
ACK = 0x02
FIN = 0x04
DATA = 0x08

MSS = 1000
MAX_PAYLOAD = 65535


def checksum(data):
    data = bytes(data)

    if len(data) % 2 == 1:
        data += b"\x00"

    total = 0

    for i in range(0, len(data), 2):
        word = (data[i] << 8) + data[i + 1]
        total += word
        total = (total & 0xFFFF) + (total >> 16)

    return (~total) & 0xFFFF


def create_packet(seq_num, ack_num, flags, window, payload=b""):
    payload = bytes(payload)

    if len(payload) > MAX_PAYLOAD:
        raise ValueError("Payload is too large")

    header = struct.pack(
        HEADER_FORMAT,
        seq_num,
        ack_num,
        flags,
        window,
        len(payload),
        0
    )

    check = checksum(header + payload)

    header = struct.pack(
        HEADER_FORMAT,
        seq_num,
        ack_num,
        flags,
        window,
        len(payload),
        check
    )

    return header + payload



def parse_packet(packet):
    packet = bytes(packet)

    if len(packet) < HEADER_SIZE:
        return None

    try:
        fields = struct.unpack(HEADER_FORMAT, packet[:HEADER_SIZE])
    except struct.error:
        return None

    seq_num = fields[0]
    ack_num = fields[1]
    flags = fields[2]
    window = fields[3]
    payload_len = fields[4]
    received_checksum = fields[5]

    payload = packet[HEADER_SIZE:]

    if len(payload) != payload_len:
        return None

    check_data = bytearray(packet)
    check_data[HEADER_SIZE - 2:HEADER_SIZE] = b"\x00\x00"

    if checksum(check_data) != received_checksum:
        return None

    return {
        "seq_num": seq_num,
        "ack_num": ack_num,
        "flags": flags,
        "window": window,
        "payload_len": payload_len,
        "checksum": received_checksum,
        "payload": payload
    }
