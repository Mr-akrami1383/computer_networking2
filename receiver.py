
import socket
import os
import json
import hashlib
import random

from protocol import create_packet, parse_packet, SYN, ACK, FIN, DATA

HOST = "0.0.0.0"
PORT = 9000

BUFFER_SIZE = 4000
OUTPUT_DIR = "received_files"
TIMEOUT = 1
MAX_RETRIES = 30


class MiniTCPReceiver:
    def __init__(self):
        self.server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.server.bind((HOST, PORT))
        self.server.settimeout(TIMEOUT)

        self.client = None
        self.server_seq = random.randint(10000, 50000)
        self.expected_seq = 0

        self.filename = ""
        self.filesize = 0
        self.received_size = 0

        self.buffer = bytearray()

        os.makedirs(OUTPUT_DIR, exist_ok=True)

    def get_window(self):
        return BUFFER_SIZE - len(self.buffer)

    def send_packet(self, seq, ack, flags, payload=b""):
        packet = create_packet(
            seq,
            ack,
            flags,
            self.get_window(),
            payload
        )
        self.server.sendto(packet, self.client)

    def send_ack(self):
        self.send_packet(
            self.server_seq + 1,
            self.expected_seq,
            ACK
        )

    def receive_packet(self):
        try:
            packet, address = self.server.recvfrom(65535)
        except socket.timeout:
            return None

        if address != self.client:
            return None

        parsed = parse_packet(packet)

        if parsed is None:
            print("[CKSUM_ERR] Invalid packet discarded.")
            return None

        return parsed

    def handshake(self):
        print("Waiting for connection...")

        while True:
            packet, address = self.server.recvfrom(65535)
            parsed = parse_packet(packet)

            if parsed is None:
                continue

            if parsed["flags"] & SYN:
                self.client = address
                self.expected_seq = parsed["seq_num"] + 1

                self.send_packet(
                    self.server_seq,
                    self.expected_seq,
                    SYN | ACK
                )
                break

        retries = 0

        while retries < MAX_RETRIES:
            parsed = self.receive_packet()

            if parsed is None:
                retries += 1
                continue

            if parsed["flags"] & SYN:
                self.send_packet(
                    self.server_seq,
                    self.expected_seq,
                    SYN | ACK
                )
                continue

            if parsed["flags"] & ACK:
                if parsed["ack_num"] == self.server_seq + 1:
                    print("[CONN] Connection established.")
                    return True

        return False

    def receive_metadata(self):
        retries = 0

        while retries < MAX_RETRIES:
            parsed = self.receive_packet()

            if parsed is None:
                retries += 1
                continue

            if parsed["flags"] & ACK and parsed["payload"]:
                try:
                    metadata = json.loads(
                        parsed["payload"].decode("utf-8")
                    )

                    filename = metadata["filename"]
                    filesize = metadata["filesize"]

                    if not isinstance(filename, str) or not filename:
                        continue

                    if not isinstance(filesize, int) or filesize < 0:
                        continue

                    self.filename = os.path.basename(
                        filename.replace("\\", "/")
                    )

                    if self.filename in ("", ".", ".."):
                        continue

                    self.filesize = filesize

                    self.send_ack()
                    return True

                except (ValueError, KeyError, TypeError):
                    continue

        return False

    def flush_buffer(self, output):
        if self.buffer:
            output.write(self.buffer)
            output.flush()
            self.buffer.clear()

    def receive_data(self):
        path = os.path.join(
            OUTPUT_DIR,
            "recv_" + self.filename
        )

        retries = 0

        with open(path, "wb") as output:
            while retries < MAX_RETRIES:
                parsed = self.receive_packet()

                if parsed is None:
                    retries += 1
                    continue

                retries = 0

                flags = parsed["flags"]
                seq = parsed["seq_num"]
                payload = parsed["payload"]

                if flags & DATA:
                    if seq == self.expected_seq:
                        if len(payload) > self.get_window():
                            self.send_ack()
                            continue

                        self.buffer.extend(payload)
                        self.received_size += len(payload)
                        self.expected_seq += 1

                        self.send_ack()

                        if self.get_window() == 0:
                            self.flush_buffer(output)
                            self.send_ack()

                    else:
                        if seq > self.expected_seq:
                            print(
                                f"[OUT_OF_ORDER] Expected {self.expected_seq}, "
                                f"got {seq}"
                            )
                        else:
                            print(f"[DUPLICATE] Seq #{seq}")

                        self.send_ack()

                elif flags & FIN:
                    if self.received_size != self.filesize:
                        self.send_ack()
                        continue

                    self.flush_buffer(output)
                    self.expected_seq = seq + 1
                    self.send_ack()
                    return True

        return False

    def create_report(self):
        path = os.path.join(
            OUTPUT_DIR,
            "recv_" + self.filename
        )

        sha256 = hashlib.sha256()

        with open(path, "rb") as file:
            while True:
                data = file.read(4096)

                if not data:
                    break

                sha256.update(data)

        return {
            "filename": self.filename,
            "filesize": os.path.getsize(path),
            "sha256": sha256.hexdigest()
        }

    def finish_connection(self, report):
        payload = json.dumps(report).encode("utf-8")

        self.send_packet(
            self.server_seq + 1,
            self.expected_seq,
            ACK,
            payload
        )

        self.server_seq += 1

        self.send_packet(
            self.server_seq,
            self.expected_seq,
            FIN | ACK
        )

        retries = 0

        while retries < MAX_RETRIES:
            parsed = self.receive_packet()

            if parsed is None:
                retries += 1
                continue

            if parsed["flags"] & FIN:
                self.send_packet(
                    self.server_seq,
                    self.expected_seq,
                    ACK
                )

            elif parsed["flags"] & ACK:
                if parsed["ack_num"] == self.server_seq + 1:
                    print("[CONN] Connection closed.")
                    return True

        return False

    def start(self):
        print("Mini-TCP Receiver ready on port 9000.")

        try:
            while True:
                self.buffer.clear()
                self.received_size = 0
                self.filename = ""
                self.filesize = 0
                self.server_seq = random.randint(10000, 50000)

                if not self.handshake():
                    print("CONNECTION_ERROR")
                    continue

                if not self.receive_metadata():
                    print("CONNECTION_ERROR")
                    continue

                if not self.receive_data():
                    print("CONNECTION_ERROR")
                    continue

                report = self.create_report()

                print(
                    f"Saved recv_{self.filename} "
                    f"({report['filesize']} bytes)."
                )

                print("SHA-256:", report["sha256"])

                self.finish_connection(report)

        except KeyboardInterrupt:
            print("Receiver stopped.")

        finally:
            self.server.close()


if __name__ == "__main__":
    receiver = MiniTCPReceiver()
    receiver.start()
