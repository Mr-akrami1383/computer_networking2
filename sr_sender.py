import time
from dataclasses import dataclass


@dataclass
class SRSlot:
    seq_num: int
    payload: bytes
    sent_at: float
    acked: bool = False
    retransmitted: bool = False


def send_file_sr(sender, filepath, window_size=8):
    import os
    from protocol import DATA, ACK, MSS

    if window_size <= 0:
        raise ValueError("window_size must be greater than zero")

    filesize = os.path.getsize(filepath)
    base = sender.seq_num
    next_seq = base
    slots = {}
    eof = False
    sent_size = 0
    consecutive_timeouts = 0
    max_consecutive_timeouts = 30

    print("[SR] Starting Selective Repeat transmission...")

    with open(filepath, "rb") as file:
        while not eof or base < next_seq:
            while not eof and next_seq < base + window_size:
                chunk = file.read(MSS)
                if not chunk:
                    eof = True
                    break

                slot = SRSlot(
                    seq_num=next_seq,
                    payload=chunk,
                    sent_at=time.monotonic(),
                )
                slots[next_seq] = slot
                sender.send_packet(next_seq, sender.ack_num, DATA, chunk)
                next_seq += 1

            now = time.monotonic()
            expired = [
                seq for seq, slot in slots.items()
                if not slot.acked and now - slot.sent_at >= sender.rto
            ]

            if expired:
                consecutive_timeouts += 1
                if consecutive_timeouts >= max_consecutive_timeouts:
                    print("[SR] Maximum consecutive timeouts reached.")
                    return False

                for seq in expired:
                    slot = slots[seq]
                    sender.send_packet(seq, sender.ack_num, DATA, slot.payload)
                    slot.sent_at = time.monotonic()
                    slot.retransmitted = True
                    sender.data_retransmissions += 1
                    sender.data_timeouts += 1
                    print(f"[TIMEOUT] Seq #{seq} -> [RETRANSMIT] Only Seq #{seq}")

            sender.sock.settimeout(0.05)
            try:
                parsed = sender.receive_packet()
            except (TimeoutError, OSError):
                continue

            if not parsed or not (parsed["flags"] & ACK):
                continue

            ack_seq = parsed["ack_num"]
            slot = slots.get(ack_seq)
            if slot is None or slot.acked:
                continue

            slot.acked = True
            sent_size += len(slot.payload)
            sender.acked_bytes = sent_size
            consecutive_timeouts = 0

            if not slot.retransmitted:
                sender.update_rto(time.monotonic() - slot.sent_at)

            while base < next_seq:
                base_slot = slots.get(base)
                if base_slot is None or not base_slot.acked:
                    break
                del slots[base]
                base += 1

    sender.seq_num = next_seq
    print(f"[SR] File transmission completed ({sent_size}/{filesize} bytes acknowledged).")
    return sent_size == filesize
