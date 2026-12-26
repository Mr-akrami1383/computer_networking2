
import socket
import os
import json
import hashlib
import random
import threading
import queue

from protocol import create_packet, parse_packet, SYN, ACK, FIN, DATA

HOST = "0.0.0.0"
PORT = 9000

BUFFER_SIZE = 2 * 1024 * 1024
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
        self.mode = "gbn"
        self.raw_chunks = {}
        self.raw_initial_seq = None

        self.buffer = queue.Queue()
        self.buffer_used = 0
        self.buffer_lock = threading.Lock()

        self.writer = None
        self.output_path = ""

        os.makedirs(OUTPUT_DIR, exist_ok=True)

    def get_window(self):
        with self.buffer_lock:
            return BUFFER_SIZE - self.buffer_used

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
            try:
                packet, address = self.server.recvfrom(65535)
            except socket.timeout:
                continue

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

                    if type(filesize) is not int or filesize < 0:
                        continue

                    filename = os.path.basename(
                        filename.replace("\\", "/")
                    )

                    if filename in ("", ".", ".."):
                        continue

                    self.filename = filename
                    self.filesize = filesize
                    self.mode = metadata.get("mode", "gbn")
                    if self.mode not in ("raw", "gbn", "stop_and_wait", "sr"):
                        self.mode = "gbn"

                    self.output_path = os.path.join(
                        OUTPUT_DIR,
                        "recv_" + filename
                    )

                    self.send_ack()
                    return True

                except (ValueError, KeyError, TypeError, UnicodeDecodeError):
                    continue

        return False

    def writer_loop(self, output):
        while True:
            data = self.buffer.get()

            if data is None:
                self.buffer.task_done()
                break

            output.write(data)
            output.flush()

            with self.buffer_lock:
                self.buffer_used -= len(data)

            self.buffer.task_done()

    def start_writer(self, output):
        self.writer = threading.Thread(
            target=self.writer_loop,
            args=(output,)
        )
        self.writer.start()

    def stop_writer(self):
        if self.writer is not None:
            self.buffer.join()
            self.buffer.put(None)
            self.writer.join()
            self.writer = None

    def receive_raw_data(self):
        retries = 0
        self.raw_chunks = {}
        self.raw_initial_seq = None

        while retries < MAX_RETRIES:
            parsed = self.receive_packet()
            if parsed is None:
                retries += 1
                continue
            retries = 0
            flags = parsed["flags"]
            if flags & DATA:
                seq = parsed["seq_num"]
                if self.raw_initial_seq is None:
                    self.raw_initial_seq = seq
                if seq not in self.raw_chunks:
                    self.raw_chunks[seq] = parsed["payload"]
                    self.received_size += len(parsed["payload"])
            elif flags & FIN:
                with open(self.output_path, "wb") as output:
                    for seq in sorted(self.raw_chunks):
                        output.write(self.raw_chunks[seq])
                self.expected_seq = parsed["seq_num"] + 1
                self.send_ack()
                if self.received_size != self.filesize:
                    missing_bytes = max(0, self.filesize - self.received_size)
                    missing_packets = (missing_bytes + 999) // 1000
                    print(
                        f"[INTEGRITY] Incomplete raw file: expected {self.filesize} bytes, "
                        f"received {self.received_size} bytes "
                        f"({missing_packets} packets missing)."
                    )
                return True
        return False

    def receive_data(self):
        if self.mode == "raw":
            return self.receive_raw_data()

        retries = 0

        with open(self.output_path, "wb") as output:
            self.start_writer(output)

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

                    if len(payload) == 0:
                        self.send_ack()
                        continue

                    if seq == self.expected_seq:

                        if len(payload) > self.get_window():
                            self.send_ack()
                            continue

                        with self.buffer_lock:
                            self.buffer_used += len(payload)

                        self.buffer.put(payload)

                        self.received_size += len(payload)
                        self.expected_seq += 1

                        self.send_ack()

                    else:
                        if seq > self.expected_seq:
                            print(
                                f"[OUT_OF_ORDER] Expected #{self.expected_seq}, "
                                f"got #{seq}"
                            )
                        else:
                            print(f"[DUPLICATE] Seq #{seq}")

                        self.send_ack()

                elif flags & FIN:
                    self.stop_writer()
                    if self.received_size != self.filesize:
                        missing_bytes = max(0, self.filesize - self.received_size)
                        missing_packets = (missing_bytes + 999) // 1000
                        print(
                            f"[INTEGRITY] Incomplete file: expected {self.filesize} bytes, "
                            f"received {self.received_size} bytes "
                            f"(approximately {missing_packets} missing packets)."
                        )
                    self.expected_seq = seq + 1
                    self.send_ack()
                    return True

            self.stop_writer()

        return False

    def create_report(self):
        sha256 = hashlib.sha256()

        with open(self.output_path, "rb") as file:
            while True:
                data = file.read(4096)

                if not data:
                    break

                sha256.update(data)

        return {
            "filename": self.filename,
            "filesize": os.path.getsize(self.output_path),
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
                self.client = None
                self.expected_seq = 0
                self.filename = ""
                self.filesize = 0
                self.received_size = 0
                self.mode = "gbn"
                self.raw_chunks = {}
                self.raw_initial_seq = None
                self.buffer = queue.Queue()
                self.buffer_used = 0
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
                    f"Saved {os.path.basename(self.output_path)} "
                    f"({report['filesize']} bytes)."
                )

                print("SHA-256:", report["sha256"])

                self.finish_connection(report)

        except KeyboardInterrupt:
            print("Receiver stopped.")

        finally:
            self.stop_writer()
            self.server.close()


if __name__ == "__main__":
    receiver = MiniTCPReceiver()
    receiver.start()
