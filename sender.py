
import socket
import random
import json
import os
import time
import hashlib

from protocol import create_packet, parse_packet, SYN, ACK, FIN, DATA, MSS
from channel import ChannelSimulator


HOST = "127.0.0.1"
PORT = 9000

INITIAL_RTO = 0.5
MIN_RTO = 0.02
MAX_RTO = 5.0
MAX_RETRIES = 30
HANDSHAKE_RETRIES = 5
WINDOW_SIZE = 4096


class TCPReno:

    def __init__(self):
        self.cwnd = MSS
        self.ssthresh = 16 * MSS
        self.state = "SLOW_START"
        self.duplicate_acks = 0
        self.history = []
        self.record("INITIAL")

    def record(self, event):
        self.history.append({
            "cwnd": self.cwnd,
            "ssthresh": self.ssthresh,
            "state": self.state,
            "event": event
        })

    def on_new_ack(self):
        self.duplicate_acks = 0

        if self.state == "FAST_RECOVERY":
            self.cwnd = self.ssthresh
            self.state = "CONGESTION_AVOIDANCE"

        elif self.state == "SLOW_START":
            self.cwnd += MSS

            if self.cwnd >= self.ssthresh:
                self.state = "CONGESTION_AVOIDANCE"

        elif self.state == "CONGESTION_AVOIDANCE":
            self.cwnd += (MSS * MSS) / self.cwnd

        self.record("NEW_ACK")

    def on_duplicate_ack(self):
        self.duplicate_acks += 1

        if self.state == "FAST_RECOVERY":
            self.cwnd += MSS

        elif self.duplicate_acks == 3:
            self.ssthresh = max(int(self.cwnd / 2), MSS)
            self.cwnd = self.ssthresh + 3 * MSS
            self.state = "FAST_RECOVERY"

        self.record("DUPLICATE_ACK")

    def on_timeout(self):
        self.ssthresh = max(int(self.cwnd / 2), MSS)
        self.cwnd = MSS
        self.state = "SLOW_START"
        self.duplicate_acks = 0
        self.record("TIMEOUT")


class TCPTahoe:

    def __init__(self):
        self.cwnd = MSS
        self.ssthresh = 16 * MSS
        self.state = "SLOW_START"
        self.duplicate_acks = 0
        self.history = []
        self.record("INITIAL")

    def record(self, event):
        self.history.append({
            "cwnd": self.cwnd,
            "ssthresh": self.ssthresh,
            "state": self.state,
            "event": event
        })

    def on_new_ack(self):
        self.duplicate_acks = 0

        if self.state == "SLOW_START":
            self.cwnd += MSS

            if self.cwnd >= self.ssthresh:
                self.state = "CONGESTION_AVOIDANCE"

        elif self.state == "CONGESTION_AVOIDANCE":
            self.cwnd += (MSS * MSS) / self.cwnd

        self.record("NEW_ACK")

    def on_duplicate_ack(self):
        self.duplicate_acks += 1

        if self.duplicate_acks == 3:
            self.ssthresh = max(int(self.cwnd / 2), MSS)
            self.cwnd = MSS
            self.state = "SLOW_START"

        self.record("DUPLICATE_ACK")

    def on_timeout(self):
        self.ssthresh = max(int(self.cwnd / 2), MSS)
        self.cwnd = MSS
        self.state = "SLOW_START"
        self.duplicate_acks = 0
        self.record("TIMEOUT")


class LiveDashboard:

    def __init__(self):
        try:
            import matplotlib.pyplot as plt
        except ImportError:
            raise RuntimeError(
                "Install matplotlib: pip install matplotlib"
            )

        self.plt = plt
        self.steps = []
        self.cwnd_values = []
        self.ssthresh_values = []
        self.throughput_values = []

        self.last_time = time.monotonic()
        self.last_bytes = 0
        self.last_rate = 0.0
        self.active = True

        plt.ion()

        self.fig, (self.ax_window, self.ax_rate) = plt.subplots(
            2,
            1,
            figsize=(11, 8)
        )

        self.fig.suptitle("Mini-TCP Real-Time Dashboard")

        self.cwnd_line, = self.ax_window.plot(
            [],
            [],
            marker="o",
            label="cwnd"
        )

        self.ssthresh_line, = self.ax_window.plot(
            [],
            [],
            linestyle="--",
            label="ssthresh"
        )

        self.rate_line, = self.ax_rate.plot(
            [],
            [],
            marker=".",
            label="Throughput"
        )

        self.ax_window.set_title("Congestion Window")
        self.ax_window.set_xlabel("ACK / Event Number")
        self.ax_window.set_ylabel("Window Size (MSS)")
        self.ax_window.legend()
        self.ax_window.grid(True)

        self.ax_rate.set_title("Live Throughput")
        self.ax_rate.set_xlabel("ACK / Event Number")
        self.ax_rate.set_ylabel("Throughput (KiB/s)")
        self.ax_rate.legend()
        self.ax_rate.grid(True)

        self.fig.tight_layout()
        self.fig.show()
        self.plt.pause(0.1)

    def update(self, cc, acknowledged_bytes):
        if not self.active:
            return

        now = time.monotonic()
        elapsed = max(now - self.last_time, 0.000001)

        new_bytes = max(
            0,
            acknowledged_bytes - self.last_bytes
        )

        if new_bytes > 0:
            self.last_rate = (
                new_bytes / 1024
            ) / elapsed

        self.last_time = now
        self.last_bytes = acknowledged_bytes

        step = len(self.steps)

        self.steps.append(step)
        self.cwnd_values.append(cc.cwnd / MSS)
        self.ssthresh_values.append(cc.ssthresh / MSS)
        self.throughput_values.append(self.last_rate)

        self.cwnd_line.set_data(
            self.steps,
            self.cwnd_values
        )

        self.ssthresh_line.set_data(
            self.steps,
            self.ssthresh_values
        )

        self.rate_line.set_data(
            self.steps,
            self.throughput_values
        )

        self.ax_window.relim()
        self.ax_window.autoscale_view()

        self.ax_rate.relim()
        self.ax_rate.autoscale_view()

        self.fig.canvas.draw_idle()
        self.plt.pause(0.001)

    def close(self):
        if self.active:
            self.active = False
            self.plt.close(self.fig)


class MiniTCPSender:

    def __init__(
        self,
        host=HOST,
        port=PORT,
        loss=0.0,
        corrupt=0.0,
        delay_ms=0,
        reorder=0.0,
        cc_type="reno"
    ):
        self.host = host
        self.port = port
        self.server_address = (host, port)

        self.sock = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM
        )
        self.sock.settimeout(INITIAL_RTO)

        self.channel = ChannelSimulator(
            loss_rate=loss,
            corruption_rate=corrupt,
            delay_ms=delay_ms,
            reorder_rate=reorder
        )

        self.seq_num = random.randint(10000, 50000)
        self.ack_num = 0
        self.state = "CLOSED"

        self.srtt = None
        self.rttvar = None
        self.rto = INITIAL_RTO

        if cc_type == "tahoe":
            self.cc = TCPTahoe()
        else:
            self.cc = TCPReno()

        self.cc_type = cc_type

        self.total_sent = 0
        self.total_retransmissions = 0
        self.timeouts = 0
        self.data_packets_sent = 0
        self.fast_retransmissions = 0
        self.data_bytes_sent = 0
        self.data_retransmissions = 0
        self.data_timeouts = 0

        self.receiver_report = None
        self.report_received_at = None
        self.delay_ms = delay_ms

        self.completion_time = 0
        self.goodput = 0

        self.dashboard = None
        self.dashboard_enabled = False
        self.acked_bytes = 0

    def update_dashboard(self):
        if self.dashboard_enabled and self.dashboard is not None:
            try:
                self.dashboard.update(
                    self.cc,
                    self.acked_bytes
                )
            except Exception as error:
                print("[DASHBOARD] Update error:", error)
                self.dashboard_enabled = False

    def _send_raw(self, packet):
        self.sock.sendto(packet, self.server_address)

    def send_packet(self, seq, ack, flags, payload=b""):
        packet = create_packet(
            seq,
            ack,
            flags,
            WINDOW_SIZE,
            payload
        )

        if flags & DATA:
            self.channel.send(packet, self._send_raw)
            self.data_packets_sent += 1
            self.data_bytes_sent += len(payload)
        else:
            self._send_raw(packet)

        self.total_sent += 1

    def receive_packet(self):
        packet, address = self.sock.recvfrom(65535)

        if address != self.server_address:
            return None

        parsed = parse_packet(packet)

        if parsed is None:
            print("[CKSUM_ERR] Invalid packet received.")
            return None

        return parsed

    def update_rto(self, sample_rtt):
        if self.srtt is None:
            self.srtt = sample_rtt
            self.rttvar = sample_rtt / 2

        else:
            old_srtt = self.srtt

            self.rttvar = (
                0.75 * self.rttvar
                + 0.25 * abs(old_srtt - sample_rtt)
            )

            self.srtt = (
                0.875 * old_srtt
                + 0.125 * sample_rtt
            )

        self.rto = max(
            MIN_RTO,
            min(self.srtt + 4 * self.rttvar, MAX_RTO)
        )

        print(
            f"[RTT] SRTT={self.srtt:.3f}s | "
            f"RTO={self.rto:.3f}s"
        )

    def connect(self):
        print("[CONN] Starting handshake...")
        self.state = "SYN_SENT"

        syn_seq = self.seq_num

        for attempt in range(HANDSHAKE_RETRIES):
            try:
                self.sock.settimeout(self.rto)
                start_time = time.monotonic()

                self.send_packet(syn_seq, 0, SYN)

                print(
                    f"[CONN] Sending SYN "
                    f"(attempt {attempt + 1}/{HANDSHAKE_RETRIES})..."
                )

                parsed = self.receive_packet()

                if parsed is None:
                    continue

                flags = parsed["flags"]

                if (flags & (SYN | ACK)) != (SYN | ACK):
                    continue

                if parsed["ack_num"] != syn_seq + 1:
                    continue

                self.ack_num = parsed["seq_num"] + 1
                self.seq_num = syn_seq + 1

                self.send_packet(
                    self.seq_num,
                    self.ack_num,
                    ACK
                )

                self.update_rto(
                    time.monotonic() - start_time
                )

                self.state = "ESTABLISHED"

                print(
                    "[CONN] SYN -> SYN-ACK -> ACK "
                    "(ESTABLISHED)"
                )

                return True

            except socket.timeout:
                self.timeouts += 1
                self.total_retransmissions += 1
                self.rto = min(self.rto * 2, MAX_RTO)

                print("[TIMEOUT] Handshake timeout.")

            except OSError as error:
                print("[ERROR]", error)
                self.state = "CLOSED"
                return False

        self.state = "CLOSED"
        print("[CONN] Handshake failed. CONNECTION_ERROR")

        return False

    def send_reliable(self, flags, payload=b"", consume_seq=True):
        current_seq = self.seq_num

        expected_ack = (
            current_seq + 1 if consume_seq else current_seq
        )

        for attempt in range(MAX_RETRIES):
            try:
                if attempt > 0 and flags & DATA:
                    self.data_retransmissions += 1

                self.sock.settimeout(self.rto)
                start_time = time.monotonic()

                self.send_packet(
                    current_seq,
                    self.ack_num,
                    flags,
                    payload
                )

                while True:
                    parsed = self.receive_packet()

                    if parsed is None:
                        continue

                    if not (parsed["flags"] & ACK):
                        continue

                    if parsed["ack_num"] != expected_ack:
                        continue

                    if attempt == 0:
                        self.update_rto(
                            time.monotonic() - start_time
                        )

                    self.ack_num = parsed["ack_num"]

                    if consume_seq:
                        self.seq_num = expected_ack

                    return parsed

            except socket.timeout:
                self.timeouts += 1
                self.total_retransmissions += 1

                if flags & DATA:
                    self.data_timeouts += 1

                self.rto = min(
                    self.rto * 2,
                    MAX_RTO
                )

                print(
                    f"[TIMEOUT] Retransmitting packet "
                    f"{attempt + 1}/{MAX_RETRIES}"
                )

            except OSError as error:
                print("[ERROR]", error)
                return None

        print("[ERROR] Maximum retransmissions reached.")

        return None

    def send_metadata(self, filepath):
        metadata = {
            "filename": os.path.basename(filepath),
            "filesize": os.path.getsize(filepath)
        }

        payload = json.dumps(metadata).encode("utf-8")

        print("[FILE] Sending metadata...")
        print("[FILE] Name:", metadata["filename"])
        print("[FILE] Size:", metadata["filesize"], "bytes")

        result = self.send_reliable(
            ACK,
            payload,
            consume_seq=False
        )

        if result is None:
            print("[ERROR] Metadata transmission failed.")
            return False

        print("[FILE] Metadata sent successfully.")

        return True

    def send_file(self, filepath):
        filesize = os.path.getsize(filepath)
        sent_size = 0

        print("[DATA] Starting file transmission...")

        with open(filepath, "rb") as file:
            while True:
                chunk = file.read(MSS)

                if not chunk:
                    break

                result = self.send_reliable(
                    DATA,
                    chunk
                )

                if result is None:
                    print("[ERROR] Data transmission failed.")
                    return False

                sent_size += len(chunk)

                progress = sent_size / filesize * 100

                print(
                    f"[DATA] {sent_size}/{filesize} bytes "
                    f"({progress:.1f}%)"
                )

        print("[DATA] File transmission completed.")

        return True

    def send_file_gbn(self, filepath):
        filesize = os.path.getsize(filepath)
        sent_size = 0

        base = self.seq_num
        next_seq = base

        pending = {}
        eof = False
        duplicate_acks = 0
        timer_start = None
        consecutive_timeouts = 0

        self.acked_bytes = 0

        print("[GBN] Starting window-based transmission...")

        with open(filepath, "rb") as file:

            while not eof or pending:

                window_packets = max(
                    1,
                    int(self.cc.cwnd // MSS)
                )

                while (
                    not eof
                    and next_seq < base + window_packets
                ):
                    chunk = file.read(MSS)

                    if not chunk:
                        eof = True
                        break

                    pending[next_seq] = {
                        "payload": chunk,
                        "retransmitted": False
                    }

                    self.send_packet(
                        next_seq,
                        self.ack_num,
                        DATA,
                        chunk
                    )

                    if timer_start is None:
                        timer_start = time.monotonic()

                    next_seq += 1

                if not pending:
                    timer_start = None
                    continue

                elapsed = time.monotonic() - timer_start
                remaining = self.rto - elapsed

                if remaining <= 0:
                    parsed = None
                else:
                    try:
                        self.sock.settimeout(remaining)
                        parsed = self.receive_packet()

                    except socket.timeout:
                        parsed = None

                if parsed is None:
                    if remaining > 0:
                        continue

                    self.timeouts += 1
                    self.data_timeouts += 1
                    consecutive_timeouts += 1

                    self.cc.on_timeout()
                    self.update_dashboard()

                    self.rto = min(
                        self.rto * 2,
                        MAX_RTO
                    )

                    print(
                        f"[TIMEOUT] Seq #{base} (RTO={self.rto * 1000:.1f} ms) -> "
                        f"[RETRANSMIT] Window ({len(pending)} packets)"
                    )

                    if consecutive_timeouts >= HANDSHAKE_RETRIES:
                        print("[CONN] Consecutive GBN timeouts -> CONNECTION_ERROR")
                        return False

                    for seq, packet_data in pending.items():
                        self.send_packet(
                            seq,
                            self.ack_num,
                            DATA,
                            packet_data["payload"]
                        )

                        packet_data["retransmitted"] = True
                        self.data_retransmissions += 1

                    timer_start = time.monotonic()
                    duplicate_acks = 0

                    continue

                if not (parsed["flags"] & ACK):
                    continue

                ack_num = parsed["ack_num"]

                if ack_num > next_seq or ack_num < base:
                    continue

                if ack_num == base:
                    duplicate_acks += 1

                    self.cc.on_duplicate_ack()
                    self.update_dashboard()

                    print(
                        f"[GBN] Duplicate ACK "
                        f"{duplicate_acks}"
                    )

                    if duplicate_acks == 3 and base in pending:
                        packet_data = pending[base]

                        self.send_packet(
                            base,
                            self.ack_num,
                            DATA,
                            packet_data["payload"]
                        )

                        packet_data["retransmitted"] = True

                        self.data_retransmissions += 1
                        self.fast_retransmissions += 1

                        self.cc.history.append({
                            "cwnd": self.cc.cwnd,
                            "ssthresh": self.cc.ssthresh,
                            "state": self.cc.state,
                            "event": "FAST_RTX",
                        })

                        print(
                            f"[FAST_RTX] Retransmitting "
                            f"packet {base}"
                        )

                        timer_start = time.monotonic()

                    continue

                acknowledged = [
                    seq
                    for seq in range(base, ack_num)
                    if seq in pending
                ]

                if not acknowledged:
                    continue

                sample_packet = pending[acknowledged[-1]]

                if not sample_packet["retransmitted"]:
                    self.update_rto(
                        time.monotonic() - timer_start
                    )

                for seq in acknowledged:
                    packet_data = pending.pop(seq)
                    sent_size += len(packet_data["payload"])

                self.acked_bytes = sent_size

                base = ack_num
                duplicate_acks = 0
                consecutive_timeouts = 0

                self.ack_num = ack_num

                self.cc.on_new_ack()
                self.update_dashboard()

                timer_start = (
                    time.monotonic()
                    if pending
                    else None
                )

                progress = sent_size / filesize * 100

                print(
                    f"[GBN] ACK={ack_num} | "
                    f"Progress={progress:.1f}% | "
                    f"cwnd={self.cc.cwnd / MSS:.2f} MSS | "
                    f"ssthresh={self.cc.ssthresh / MSS:.2f} MSS | "
                    f"State={self.cc.state}"
                )

        self.seq_num = next_seq

        print("[GBN] File transmission completed.")

        return True

    def send_file_raw(self, filepath):
        filesize = os.path.getsize(filepath)
        sent_size = 0

        print("[RAW] Starting raw transmission...")

        with open(filepath, "rb") as file:
            while True:
                chunk = file.read(MSS)

                if not chunk:
                    break

                self.send_packet(
                    self.seq_num,
                    self.ack_num,
                    DATA,
                    chunk
                )

                self.seq_num += 1
                sent_size += len(chunk)

                progress = sent_size / filesize * 100

                print(
                    f"[RAW] Sent {sent_size}/{filesize} bytes "
                    f"({progress:.1f}%)"
                )

        wait_time = self.delay_ms / 1000 + 0.2
        time.sleep(wait_time)

        print("[RAW] File transmission completed.")

        return True

    def finish_sending(self):
        print("[FIN] Sending FIN...")

        result = self.send_reliable(FIN)

        if result is None:
            print("[ERROR] FIN was not acknowledged.")
            return False

        print("[FIN] FIN acknowledged.")

        return True

    def close_connection(self):
        print("[CONN] Waiting for receiver report...")

        report_received = False
        receiver_fin_seq = None

        for attempt in range(MAX_RETRIES):
            try:
                self.sock.settimeout(self.rto)
                parsed = self.receive_packet()

                if parsed is None:
                    continue

                flags = parsed["flags"]

                if (flags & ACK) and parsed["payload"]:
                    try:
                        report = json.loads(
                            parsed["payload"].decode("utf-8")
                        )

                        print("\n[REPORT] Receiver report:")
                        print(
                            json.dumps(
                                report,
                                indent=4,
                                ensure_ascii=False
                            )
                        )

                        self.receiver_report = report
                        self.report_received_at = time.monotonic()
                        report_received = True

                    except (ValueError, UnicodeDecodeError):
                        print("[ERROR] Invalid receiver report.")

                if (flags & (FIN | ACK)) == (FIN | ACK):
                    receiver_fin_seq = parsed["seq_num"]

                    self.send_packet(
                        self.seq_num,
                        receiver_fin_seq + 1,
                        ACK
                    )

                    self.state = "TIME_WAIT"

                    print(
                        "[CONN] FIN -> ACK -> FIN -> ACK "
                        "(TIME_WAIT)"
                    )

                    end_time = (
                        time.monotonic() + 2 * self.rto
                    )

                    while time.monotonic() < end_time:
                        remaining = end_time - time.monotonic()

                        self.sock.settimeout(
                            max(0.001, remaining)
                        )

                        try:
                            duplicate = self.receive_packet()

                            if duplicate is None:
                                continue

                            if (
                                duplicate["flags"] & FIN
                                and duplicate["seq_num"] == receiver_fin_seq
                            ):
                                self.send_packet(
                                    self.seq_num,
                                    receiver_fin_seq + 1,
                                    ACK
                                )

                        except socket.timeout:
                            break

                    self.state = "CLOSED"

                    print(
                        "[CONN] TIME_WAIT completed. "
                        "Connection CLOSED."
                    )

                    return report_received

            except socket.timeout:
                print(
                    f"[TIMEOUT] Waiting for receiver "
                    f"{attempt + 1}/{MAX_RETRIES}"
                )

            except OSError as error:
                print("[ERROR]", error)
                return False

        self.state = "CLOSED"

        print("[ERROR] Could not close connection properly.")

        return False

    def plot_congestion(self):
        if len(self.cc.history) < 2:
            print("[ERROR] Not enough congestion control data to plot.")
            return False

        try:
            from visualization import save_cwnd_plot
        except ImportError:
            try:
                import matplotlib.pyplot as plt  # noqa: F401
            except ImportError:
                print("[ERROR] Install matplotlib: pip install matplotlib")
                return False
            print("[ERROR] visualization module not found.")
            return False

        saved = save_cwnd_plot(
            self.cc.history,
            MSS,
            self.cc_type,
            "cwnd_plot.png",
        )
        if not saved:
            print("[ERROR] Not enough congestion control data to plot.")
            return False

        print("[PLOT] Saved cwnd_plot.png")
        return True

    def transfer_file(self, filepath, mode="stop_and_wait"):
        if not os.path.isfile(filepath):
            print("[ERROR] File does not exist:", filepath)
            print("Status: INVALID_INPUT")
            return False

        if mode not in ("raw", "stop_and_wait", "gbn", "sr"):
            print("[ERROR] Unsupported mode.")
            print("Status: INVALID_INPUT")
            return False

        filesize = os.path.getsize(filepath)

        if not self.connect():
            print("Status: CONNECTION_ERROR")
            return False

        if not self.send_metadata(filepath):
            print("Status: CONNECTION_ERROR")
            return False

        data_start_time = time.monotonic()

        if mode == "raw":
            success = self.send_file_raw(filepath)

        elif mode == "gbn":
            success = self.send_file_gbn(filepath)

        elif mode == "sr":
            from sr_sender import send_file_sr
            success = send_file_sr(self, filepath)

        else:
            success = self.send_file(filepath)

        if not success:
            print("Status: CONNECTION_ERROR")
            return False

        if not self.finish_sending():
            print("Status: CONNECTION_ERROR")
            return False

        if not self.close_connection():
            print("Status: CONNECTION_ERROR")
            return False

        if self.receiver_report is None:
            print("Status: CONNECTION_ERROR")
            return False

        elapsed = max(
            (self.report_received_at or time.monotonic())
            - data_start_time,
            0.000001
        )

        local_hash = hashlib.sha256()

        with open(filepath, "rb") as file:
            for chunk in iter(
                lambda: file.read(65536),
                b""
            ):
                local_hash.update(chunk)

        local_sha256 = local_hash.hexdigest()

        receiver_sha256 = self.receiver_report.get(
            "sha256",
            ""
        )

        received_bytes = self.receiver_report.get(
            "filesize",
            0
        )

        integrity = (
            "MATCH"
            if local_sha256 == receiver_sha256
            and received_bytes == filesize
            else "MISMATCH"
        )

        throughput = (
            self.data_bytes_sent / 1024
        ) / elapsed

        goodput = (
            received_bytes / 1024
        ) / elapsed

        self.completion_time = elapsed
        self.goodput = goodput

        srtt_ms = (
            self.srtt * 1000
            if self.srtt is not None
            else 0
        )

        print("\n========== TRANSFER SUMMARY ==========")
        print("Mode:", mode)
        print("Status: OK")

        print(
            f"File: {os.path.basename(filepath)} "
            f"({filesize} bytes)"
        )

        print(
            f"Packets Sent: {self.data_packets_sent} "
            f"(Retransmissions: {self.data_retransmissions}, "
            f"FastRtx: {self.fast_retransmissions}, "
            f"Timeouts: {self.data_timeouts})"
        )

        print(f"Completion Time: {elapsed:.3f} s")
        print(f"Throughput: {throughput:.2f} KiB/s")
        print(f"Goodput: {goodput:.2f} KiB/s")
        print(f"Final EstRTT: {srtt_ms:.2f} ms")
        print(f"Final RTO: {self.rto * 1000:.2f} ms")
        print("Integrity:", integrity)

        return True

    def close(self):
        self.channel.close()
        self.sock.close()


def compare_cc(filepath, loss, delay_ms):

    results = {}

    algorithms = ["reno", "tahoe"]

    for algorithm in algorithms:

        print(
            f"\n[COMPARE] Running TCP {algorithm.upper()}..."
        )

        random.seed(12345)

        sender = MiniTCPSender(
            loss=loss,
            corrupt=0,
            delay_ms=delay_ms,
            reorder=0,
            cc_type=algorithm
        )

        try:
            success = sender.transfer_file(
                filepath,
                "gbn"
            )

            if not success:
                print(
                    f"[COMPARE] TCP {algorithm.upper()} failed."
                )
                return False

            if sender.receiver_report is None:
                return False

            results[algorithm] = {
                "time": sender.completion_time,
                "goodput": sender.goodput,
                "history": list(sender.cc.history)
            }

        finally:
            sender.close()

    try:
        import matplotlib.pyplot as plt

    except ImportError:
        print(
            "[ERROR] Install matplotlib: pip install matplotlib"
        )
        return False

    plt.figure(figsize=(11, 6))

    for algorithm in algorithms:

        history = results[algorithm]["history"]

        cwnd = [
            item["cwnd"] / MSS
            for item in history
        ]

        plt.plot(
            range(len(cwnd)),
            cwnd,
            marker="o",
            label=algorithm.upper()
        )

    plt.xlabel("ACK / Event Number")
    plt.ylabel("Congestion Window (MSS)")
    plt.title("TCP Tahoe vs TCP Reno")

    plt.legend()
    plt.grid(True)
    plt.tight_layout()

    plt.savefig("tahoe_vs_reno.png")
    plt.close()

    print("\n========== TCP COMPARISON ==========")

    print(
        f"Reno  -> Completion Time: "
        f"{results['reno']['time']:.2f} s | "
        f"Goodput: {results['reno']['goodput']:.2f} KiB/s"
    )

    print(
        f"Tahoe -> Completion Time: "
        f"{results['tahoe']['time']:.2f} s | "
        f"Goodput: {results['tahoe']['goodput']:.2f} KiB/s"
    )

    print(
        "Comparison chart saved to tahoe_vs_reno.png"
    )

    return True


def parse_send_command(parts):
    if len(parts) != 7:
        raise ValueError(
            "Usage: send <file> <mode> <loss> "
            "<corrupt> <delay_ms> <reorder>"
        )

    filepath = parts[1]
    mode = parts[2]

    if mode not in ("raw", "stop_and_wait", "gbn","sr"):
        raise ValueError("Invalid mode.")

    try:
        loss = float(parts[3])
        corrupt = float(parts[4])
        delay_ms = int(parts[5])
        reorder = float(parts[6])

    except ValueError:
        raise ValueError("Invalid numeric arguments.")

    if not all(
        0 <= value <= 1
        for value in (loss, corrupt, reorder)
    ):
        raise ValueError(
            "Probabilities must be between 0 and 1."
        )

    if delay_ms < 0:
        raise ValueError("delay_ms cannot be negative.")

    if not os.path.isfile(filepath):
        raise ValueError(
            f"File does not exist: {filepath}"
        )

    return (
        filepath,
        mode,
        loss,
        corrupt,
        delay_ms,
        reorder
    )


if __name__ == "__main__":
    print("Mini-TCP Sender ready.")

    last_sender = None
    dashboard_enabled = False

    while True:
        try:
            command = input("Enter command: ").strip()

            if not command:
                continue

            if command == "exit":
                if last_sender and last_sender.dashboard:
                    last_sender.dashboard.close()

                print("Bye.")
                break

            parts = command.split()

            if parts[0] == "send":

                try:
                    (
                        filepath,
                        mode,
                        loss,
                        corrupt,
                        delay_ms,
                        reorder
                    ) = parse_send_command(parts)

                    sender = MiniTCPSender(
                        loss=loss,
                        corrupt=corrupt,
                        delay_ms=delay_ms,
                        reorder=reorder
                    )

                    last_sender = sender
                    sender.dashboard_enabled = dashboard_enabled

                    if dashboard_enabled:
                        try:
                            sender.dashboard = LiveDashboard()
                            print("[DASHBOARD] Live dashboard started.")

                        except RuntimeError as error:
                            print("[DASHBOARD] Error:", error)
                            sender.dashboard_enabled = False

                    try:
                        sender.transfer_file(
                            filepath,
                            mode
                        )

                    finally:
                        sender.close()

                except ValueError as error:
                    print("[ERROR]", error)

            elif parts[0] == "dashboard":

                if len(parts) != 2 or parts[1] not in ("on", "off"):
                    print("Usage: dashboard on | dashboard off")
                    continue

                if parts[1] == "on":
                    dashboard_enabled = True
                    print("[DASHBOARD] Real-time dashboard enabled.")

                else:
                    dashboard_enabled = False

                    if last_sender and last_sender.dashboard:
                        last_sender.dashboard.close()
                        last_sender.dashboard = None

                    print("[DASHBOARD] Real-time dashboard disabled.")

            elif parts[0] == "compare_cc":

                if len(parts) != 4:
                    print(
                        "Usage: compare_cc <file> <loss> <delay_ms>"
                    )
                    continue

                try:
                    filepath = parts[1]
                    loss = float(parts[2])
                    delay_ms = int(parts[3])

                    if not os.path.isfile(filepath):
                        raise ValueError("File does not exist.")

                    if not 0 <= loss <= 1:
                        raise ValueError(
                            "Loss must be between 0 and 1."
                        )

                    if delay_ms < 0:
                        raise ValueError(
                            "Delay cannot be negative."
                        )

                    compare_cc(
                        filepath,
                        loss,
                        delay_ms
                    )

                except ValueError as error:
                    print("[ERROR]", error)

            elif command == "plot":

                if last_sender is None:
                    print("[ERROR] No transfer available.")

                else:
                    last_sender.plot_congestion()

            else:
                print("Invalid command.")

        except KeyboardInterrupt:
            if last_sender and last_sender.dashboard:
                last_sender.dashboard.close()

            print("\nBye.")
            break
