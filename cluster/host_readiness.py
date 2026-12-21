"""Check a macOS host before launching the paired guest drill."""

import json
import os
import re
import subprocess
import sys
import time


def counters():
    text = subprocess.check_output(["vm_stat"], text=True, timeout=6)
    fields = dict(
        re.findall(r"^(Compressions|Swapouts):\s+(\d+)\.", text, re.MULTILINE)
    )
    if set(fields) != {"Compressions", "Swapouts"}:
        raise RuntimeError("missing macOS memory counters")
    return int(fields["Compressions"]), int(fields["Swapouts"])


def ready():
    cpus = os.cpu_count()
    if not cpus:
        raise RuntimeError("unknown CPU count")
    page_bytes = os.sysconf("SC_PAGE_SIZE")
    compressed, swapped = counters()
    consecutive = 0
    for _ in range(30):
        time.sleep(12)
        current, total = counters()
        size = (current - compressed) * page_bytes
        if size < 0 or total < swapped:
            raise RuntimeError("memory counters regressed")
        load = os.getloadavg()[0]
        clear = total == swapped and size < 1 << 30 and load <= cpus
        consecutive = consecutive + 1 if clear else 0
        print(
            json.dumps(
                {
                    "unix_time": time.time(),
                    "load": load,
                    "cpus": cpus,
                    "swapouts": total - swapped,
                    "compressed_bytes": size,
                    "consecutive": consecutive,
                }
            ),
            flush=True,
        )
        if consecutive == 2:
            return True
        compressed, swapped = current, total
    return False


if __name__ == "__main__":
    if sys.platform != "darwin":
        sys.exit("This check uses macOS vm_stat")
    if not ready():
        sys.exit("Host remained busy. No trial has started.")
