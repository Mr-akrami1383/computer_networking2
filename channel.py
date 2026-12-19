
import random
import time
from concurrent.futures import ThreadPoolExecutor


class ChannelSimulator:
    def __init__(self, loss_rate=0.0, corruption_rate=0.0,
                 max_delay=0.0, reorder_rate=0.0):

        self.loss_rate = loss_rate
        self.corruption_rate = corruption_rate
        self.max_delay = max_delay
        self.reorder_rate = reorder_rate

        self.executor = ThreadPoolExecutor(max_workers=8)

    def send(self, packet, send_func):
        packet = bytes(packet)

        if random.random() < self.loss_rate:
            print("[LOSS] Packet dropped by channel")
            return

        if random.random() < self.corruption_rate:
            packet = self.corrupt(packet)
            print("[CORRUPT] Packet corrupted by channel")

        delay = random.uniform(0, self.max_delay)

        if random.random() < self.reorder_rate:
            delay += random.uniform(0.01, self.max_delay + 0.01)
            print("[REORDER] Packet delivery delayed")

        self.executor.submit(self.deliver, packet, send_func, delay)

    def corrupt(self, packet):
        if len(packet) == 0:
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
        self.executor.shutdown(wait=True)
