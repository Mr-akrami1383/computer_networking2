
import socket
import json
import os
import hashlib
import random
from protocol import create_packet, parse_packet, SYN, ACK, FIN, DATA, MSS

HOST = "0.0.0.0"
PORT = 9000

BUFFER_SIZE = 64000
OUTPUT_DIR = "received_files"
TIMEOUT = 1.0


class MiniTCPReceiver:
    def __init__(self):
        self.server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((HOST, PORT))
        self.server.settimeout(TIMEOUT)

        self.client = None
        self.server_seq = random.randint(10000, 50000)
        self.expected_seq = 0

        self.filename = ""
        self.filesize = 0
        self.received_size = 0

        self.buffer = bytearray()
        self.file = None

        os.makedirs(OUTPUT_DIR, exist_ok=True)

    def send_packet(self, seq, ack, flags, window, payload=b""):
        packet = create_packet(seq, ack, flags, window, payload)
        self.server.sendto(packet, self.client)

    def receive_packet(self):
        try:
            packet, address = self.server.recvfrom(65535)
        except socket.timeout:
            return None

        if address != self.client:
            return None

        return parse_packet(packet)

    def get_window(self):
        return max(0, BUFFER_SIZE - len(self.buffer))

    def send_ack(self):
        self.send_packet(
            self.server_seq + 1,
            self.expected_seq,
            ACK,
            self.get_window()
        )

    def handshake(self):
        print("Waiting for connection...")

        while True:
            packet, address = self.server.recvfrom(65535)
            parsed = parse_packet(packet)

            if parsed is None:
                continue

            if parsed["flags"] == SYN:
                self.client = address
                self.expected_seq = parsed["seq_num"] + 1

                self.send_packet(
                    self.server_seq,
                    self.expected_seq,
                    SYN | ACK,
                    BUFFER_SIZE
                )

                break

        while True:
            parsed = self.receive_packet()

            if parsed is None:
                continue

            if parsed["flags"] == SYN:
                self.send_packet(
                    self.server_seq,
                    self.expected_seq,
                    SYN | ACK,
                    BUFFER_SIZE
                )
                continue

            if parsed["flags"] & ACK:
                if parsed["ack_num"] == self.server_seq + 1:
                    break

        print("Connection established.")

    def receive_metadata(self):
        while True:
            parsed = self.receive_packet()

            if parsed is None:
                continue

            if parsed["flags"] & SYN:
                self.send_packet(
                    self.server_seq,
                    self.expected_seq,
                    SYN | ACK,
                    self.get_window()
                )
                continue

            if parsed["flags"] & ACK and parsed["payload"]:
                try:
                    metadata = json.loads(parsed["payload"].decode("utf-8"))

                    filename = metadata["filename"]
                    filesize = metadata["filesize"]
                    return_delay = metadata["return_delay_ms"]

                    if not isinstance(filename, str) or not filename:
                        continue

                    if not isinstance(filesize, int) or filesize < 0:
                        continue

                    if not isinstance(return_delay, (int, float)) or return_delay < 0:
                        continue

                    self.filename = filename.replace("\\", "/").split("/")[-1]
                    self.filesize = filesize

                    self.send_ack()
                    print("File information received.")
                    return

                except (ValueError, KeyError, TypeError, UnicodeDecodeError):
                    continue

    def flush_buffer(self):
        if self.buffer:
            self.file.write(self.buffer)
            self.file.flush()
            self.buffer.clear()

    def receive_data(self):
        output_path = os.path.join(OUTPUT_DIR, self.filename)

        with open(output_path, "wb") as output:
            self.file = output

            while True:
                parsed = self.receive_packet()

                if parsed is None:
                    continue

                flags = parsed["flags"]
                seq = parsed["seq_num"]
                payload = parsed["payload"]

                if flags & SYN:
                    self.send_packet(
                        self.server_seq,
                        self.expected_seq,
                        SYN | ACK,
                        self.get_window()
                    )
                    continue

                if flags & DATA:
                    if seq == self.expected_seq:
                        if len(payload) > self.get_window():
                            self.send_ack()
                            continue

                        self.buffer.extend(payload)
                        self.received_size += len(payload)
                        self.expected_seq += 1

                        if len(self.buffer) >= BUFFER_SIZE:
                            self.send_ack()
                            self.flush_buffer()

                        self.send_ack()

                    else:
                        self.send_ack()

                    continue

                if flags & FIN:
                    if seq == self.expected_seq:
                        self.flush_buffer()
                        self.expected_seq += 1

                    self.send_ack()
                    break

            self.flush_buffer()

        print("File received successfully.")

    def report(self):
        path = os.path.join(OUTPUT_DIR, self.filename)

        actual_size = os.path.getsize(path)

        sha256 = hashlib.sha256()

        with open(path, "rb") as file:
            while True:
                data = file.read(4096)

                if not data:
                    break

                sha256.update(data)

        print("\nTransfer Report")
        print("-------------------------")
        print("Filename:", self.filename)
        print("Expected size:", self.filesize)
        print("Actual size:", actual_size)
        print("SHA-256:", sha256.hexdigest())
        print("-------------------------")

        return actual_size, sha256.hexdigest()

    def close(self):
        if self.file and not self.file.closed:
            self.flush_buffer()
            self.file.close()

        self.server.close()

    def start(self):
        print("Mini-TCP Receiver ready on port 9000.")

        try:
            self.handshake()
            self.receive_metadata()
            self.receive_data()
            self.report()

        finally:
            self.close()


if __name__ == "__main__":
    receiver = MiniTCPReceiver()
    receiver.start()
