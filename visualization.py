from pathlib import Path
import matplotlib.pyplot as plt


def save_cwnd_plot(history, mss, cc_type="reno", output_path="cwnd_plot.png"):
    if len(history) < 2:
        return False

    steps = list(range(len(history)))
    cwnd_mss = [item["cwnd"] / mss for item in history]
    ssthresh_mss = [item["ssthresh"] / mss for item in history]

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.step(steps, cwnd_mss, where="post", marker="o", markersize=3, label="cwnd (MSS)")
    ax.step(steps, ssthresh_mss, where="post", linestyle="--", label="ssthresh (MSS)")

    for i, item in enumerate(history):
        event = item.get("event", "")
        if event == "FAST_RTX":
            ax.scatter([i], [cwnd_mss[i]], marker="^", s=55, zorder=5)
        elif event == "TIMEOUT":
            ax.scatter([i], [cwnd_mss[i]], marker="x", s=65, zorder=5)

    ax.set_xlabel("ACK / Event Number")
    ax.set_ylabel("Window Size (MSS)")
    ax.set_title(f"TCP {cc_type.upper()} Congestion Control")
    ax.legend(loc="best")
    ax.grid(True, linestyle="--", alpha=0.5)
    fig.tight_layout()
    fig.savefig(Path(output_path), dpi=150)
    plt.close(fig)
    return True