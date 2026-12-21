"""Read per-server counters from the local HAProxy Prometheus endpoint."""

import http.client

LANGUAGES = ("c", "go", "rust")


def scrape(port, path="/metrics"):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        return response.status, response.read().decode()
    finally:
        connection.close()


def metric(port, name):
    try:
        code, text = scrape(port)
    except OSError:
        return {}
    if code != 200:
        return {}
    result = {}
    for line in text.splitlines():
        if not line.startswith("haproxy_server_" + name + "{"):
            continue
        if "state=" in line and 'state="UP"' not in line:
            continue
        for lang in LANGUAGES:
            if f'server="{lang}"' in line:
                result[lang] = int(float(line.split()[-1]))
    return result


def sessions(port):
    counters = metric(port, "sessions_total")
    if set(counters) != set(LANGUAGES):
        raise RuntimeError("incomplete HAProxy session counters")
    return counters
