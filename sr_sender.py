import time
from dataclasses import dataclass


@dataclass
class SRSlot:
    seq_num: int
    payload: bytes
    sent_at: float
    acked: bool = False
    retransmitted: bool = False