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

        filesize = os.path.getsize(filepath)
        base = sender.seq_num
        next_seq = base
        slots = {}
        eof = False
        acked_seqs = set()
        sent_size = 0
        consecutive_timeouts = 0

        print("[SR] Starting Selective Repeat transmission...")
        with open(filepath, "rb") as file:
            while not eof or len(acked_seqs) < (next_seq - base):
                while not eof and next_seq < base + window_size:
                    chunk = file.read(MSS)
                    if not chunk:
                        eof = True
                        break
                    slots[next_seq] = SRSlot(next_seq, chunk, time.monotonic())
                    sender.send_packet(next_seq, sender.ack_num, DATA, chunk)
                    next_seq += 1

                now = time.monotonic()
                expired = [
                    seq for seq, slot in slots.items()
                    if not slot.acked and (now - slot.sent_at) >= sender.rto
                ]
                if expired:
                    consecutive_timeouts += 1
                    if consecutive_timeouts >= 30:
                        return False
                    for seq in expired:
                        slot = slots[seq]
                        sender.send_packet(seq, sender.ack_num, DATA, slot.payload)
                        slot.sent_at = time.monotonic()
                        slot.retransmitted = True
                        sender.data_retransmissions += 1
                        sender.data_timeouts += 1
                        print(f"[TIMEOUT] Seq #{seq} -> [RETRANSMIT] Only Seq #{seq}")

                try:
                    sender.sock.settimeout(0.05)
                    parsed = sender.receive_packet()
                except Exception:
                    continue

                if parsed and (parsed["flags"] & ACK):
                    ack_seq = parsed["ack_num"]
                    if ack_seq in slots and ack_seq not in acked_seqs:
                        slot = slots[ack_seq]
                        slot.acked = True
                        acked_seqs.add(ack_seq)
                        sent_size += len(slot.payload)
                        sender.acked_bytes = sent_size
                        consecutive_timeouts = 0
                        if not slot.retransmitted:
                            sender.update_rto(time.monotonic() - slot.sent_at)
                        while base in acked_seqs:
                            base += 1

        sender.seq_num = next_seq
        print("[SR] File transmission completed.")
        return True