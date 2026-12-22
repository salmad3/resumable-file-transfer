"""Read per-server counters from the local HAProxy Prometheus endpoint."""

import http.client
import re
from decimal import Decimal, InvalidOperation

LANGUAGES = ("c", "go", "rust")
SERVER = re.compile(r'(?:\{|,)\s*server="(c|go|rust|refusal)"(?=\s*[,}])')
PROXY = re.compile(r'(?:\{|,)\s*proxy="([^"]*)"(?=\s*[,}])')
SAMPLE = re.compile(r"[ \t]+([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)[ \t]*")


class CounterError(RuntimeError):
    """Only fixed failure labels may appear in benchmark reports."""

    def __init__(self, reason):
        super().__init__(f"{reason} HAProxy session counters")
        self.reason = reason


def scrape(port, path="/metrics"):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        return response.status, response.read().decode()
    finally:
        connection.close()


def _metric(port, name):
    try:
        code, text = scrape(port)
    except TimeoutError as error:
        raise CounterError("timeout") from error
    except (OSError, http.client.HTTPException) as error:
        raise CounterError("transport") from error
    except UnicodeError as error:
        raise CounterError("malformed") from error
    if code != 200:
        raise CounterError("http")
    result = {}
    sources = set()
    for line in text.splitlines():
        if not line.startswith("haproxy_server_" + name + "{"):
            continue
        if "state=" in line and 'state="UP"' not in line:
            continue
        servers = SERVER.findall(line)
        if not servers:
            continue
        proxies = PROXY.findall(line)
        if len(servers) != 1 or len(proxies) > 1:
            raise CounterError("duplicate")
        sources.add(proxies[0] if proxies else None)
        if len(sources) != 1:
            raise CounterError("mixed_proxy")
        # One dedicated exporter must supply exactly one integer per language.
        # Keep large counters exact even when the exporter uses exponents.
        lang = servers[0]
        if lang in result:
            raise CounterError("duplicate")
        sample = SAMPLE.fullmatch(line.rpartition("}")[2])
        if not sample:
            raise CounterError("malformed")
        try:
            value = Decimal(sample[1])
        except InvalidOperation as error:
            raise CounterError("malformed") from error
        if not (
            value.is_finite()
            and 0 <= value < 2**64
            and value == value.to_integral_value()
        ):
            raise CounterError("malformed")
        result[lang] = int(value)
    return next(iter(sources), None), result


def metric(port, name):
    try:
        _, counters = _metric(port, name)
        counters.pop("refusal", None)
        return counters
    except CounterError:
        return {}


def _session_counts(port):
    proxy, counters = _metric(port, "sessions_total")
    if not set(LANGUAGES).issubset(counters):
        raise CounterError("incomplete")
    return proxy, counters


def sessions(port):
    """Return the language map for callers inspecting one scrape."""
    _, counters = _session_counts(port)
    return {lang: counters[lang] for lang in LANGUAGES}


def session_snapshot(port):
    """Scored trials require a labeled application pool and refusal server."""
    proxy, counters = _session_counts(port)
    if not proxy or not proxy.strip():
        raise CounterError("missing_proxy")
    if "refusal" not in counters:
        raise CounterError("missing_refusal")
    return proxy, counters


def route_counts(before, final, commands):
    """Reconcile complete workloads and individual commands by the same rules."""
    proxy, after = final
    initial_proxy, initial = before
    if proxy != initial_proxy:
        return {"metrics_error": "proxy_changed"}
    routed = {name: after[name] - initial[name] for name in LANGUAGES}
    refused = after["refusal"] - initial["refusal"]
    if refused < 0 or min(routed.values()) < 0:
        return {"metrics_error": "counter_reset"}
    evidence = {"routed_sessions": routed, "refusal_sessions": refused}
    # A refusal session never satisfies the application-session requirement,
    # even if every command otherwise appears to have reached an application.
    if refused:
        evidence["metrics_error"] = "refusal_session"
    elif min(routed.values()) == 0:
        evidence["metrics_error"] = "missing_route"
    elif sum(routed.values()) != commands:
        evidence["metrics_error"] = "session_mismatch"
    return evidence
