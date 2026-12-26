import random
import time
from concurrent.futures import ThreadPoolExecutor

from protocol import parse_packet, DATA


class ChannelSimulator:
    def __init__(self, loss_rate=0.0, corruption_rate=0.0,
                 delay_ms=0, reorder_rate=0.0):
        self.loss_rate = float(loss_rate)
        self.corruption_rate = float(corruption_rate)
        self.delay_ms = max(0, int(delay_ms))
        self.reorder_rate = float(reorder_rate)
        self.random = random.Random(20261226)
        self.executor = ThreadPoolExecutor(max_workers=8)
        self.closed = False
        self.acceptance_drops = set()
        self.acceptance_drop_seen = set()
        self.acceptance_profile = False

    def set_acceptance_test_drops(self, fast_retransmit_seq=None, timeout_seq=None):
        self.acceptance_profile = True
        for seq in (fast_retransmit_seq, timeout_seq):
            if seq is not None:
                self.acceptance_drops.add(int(seq))

    def send(self, packet, send_func):
        if self.closed:
            return
        packet = bytes(packet)
        parsed = parse_packet(packet)
        is_data = parsed is not None and bool(parsed["flags"] & DATA)
        if is_data:
            seq = parsed["seq_num"]
            if seq in self.acceptance_drops and seq not in self.acceptance_drop_seen:
                self.acceptance_drop_seen.add(seq)
                print(f"[LOSS] Seq #{seq} dropped by acceptance-test profile")
                return
            if not self.acceptance_profile and self.random.random() < self.loss_rate:
                print(f"[LOSS] Seq #{seq} dropped by channel")
                return
            if self.random.random() < self.corruption_rate:
                packet = self.corrupt(packet)
                print(f"[CORRUPT] Seq #{seq} corrupted by channel")
        delay = self.delay_ms / 1000.0
        should_reorder = is_data and self.random.random() < self.reorder_rate
        if should_reorder:
            delay += self.random.uniform(0.01, 0.03)
            print(f"[REORDER] Seq #{parsed['seq_num']} delivery delayed")

        if should_reorder or delay > 0:
            self.executor.submit(self.deliver, packet, send_func, delay)
        else:
            send_func(packet)

    @staticmethod
    def corrupt(packet):
        if not packet:
            return packet
        data = bytearray(packet)
        index = random.randrange(len(data))
        data[index] ^= 1 << random.randrange(8)
        return bytes(data)

    @staticmethod
    def deliver(packet, send_func, delay):
        if delay > 0:
            time.sleep(delay)
        send_func(packet)

    def close(self):
        if not self.closed:
            self.closed = True
            self.executor.shutdown(wait=True)

    def lose(self):
        self.close()
