
import random
import time
from concurrent.futures import ThreadPoolExecutor

from protocol import parse_packet, DATA


class ChannelSimulator:
    def __init__(self, loss_rate=0.0, corruption_rate=0.0,
                 delay_ms=0, reorder_rate=0.0):

        self.loss_rate = loss_rate
        self.corruption_rate = corruption_rate
        self.delay_ms = delay_ms
        self.reorder_rate = reorder_rate

        self.executor = ThreadPoolExecutor(max_workers=8)
        self.closed = False

    def send(self, packet, send_func):
        if self.closed:
            return

        packet = bytes(packet)
        parsed = parse_packet(packet)

        is_data = parsed is not None and bool(parsed["flags"] & DATA)

        if is_data and random.random() < self.loss_rate:
            print("[LOSS] Packet dropped by channel")
            return

        if is_data and random.random() < self.corruption_rate:
            packet = self.corrupt(packet)
            print("[CORRUPT] Packet corrupted by channel")

        delay = self.delay_ms / 1000

        if is_data and random.random() < self.reorder_rate:
            delay += random.uniform(0.01, 0.1)
            print("[REORDER] Packet delivery delayed")

        self.executor.submit(
            self.deliver,
            packet,
            send_func,
            delay
        )

    def corrupt(self, packet):
        if not packet:
            return packet

        data = bytearray(packet)

        index = random.randint(0, len(data) - 1)
        bit = random.randint(0, 7)

        data[index] ^= 1 << bit

        return bytes(data)

    def deliver(self, packet, send_func, delay):
        if delay > 0:
            time.sleep(delay)

        send_func(packet)

    def close(self):
        if not self.closed:
            self.closed = True
            self.executor.shutdown(wait=True)

    def lose(self):
        self.close()
