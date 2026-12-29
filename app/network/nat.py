"""Finds out what kind of NAT this computer is behind, using STUN."""
import os
import socket
import struct

MAGIC_COOKIE = 0x2112A442
STUN_SERVERS = (("stun.l.google.com", 19302), ("stun.cloudflare.com", 3478))


def _query(sock: socket.socket, server: tuple) -> tuple[str, int]:
    """Ask one STUN server which public (ip, port) it sees for `sock`."""
    tx_id = os.urandom(12)
    sock.sendto(struct.pack("!HHI12s", 0x0001, 0, MAGIC_COOKIE, tx_id), server)
    while True:
        data, _ = sock.recvfrom(2048)
        if data[8:20] == tx_id:  # skip late replies to an earlier request
            break
    pos = 20
    while pos + 4 <= len(data):
        kind, length = struct.unpack_from("!HH", data, pos)
        if kind == 0x0020 and data[pos + 5] == 1:  # XOR-MAPPED-ADDRESS, IPv4
            port, ip = struct.unpack_from("!HI", data, pos + 6)
            return (socket.inet_ntoa(struct.pack("!I", ip ^ MAGIC_COOKIE)),
                    port ^ (MAGIC_COOKIE >> 16))
        pos += 4 + ((length + 3) & ~3)
    raise OSError("No mapped address in the STUN reply")


def classify(local: tuple, mapped: list) -> str:
    """Name the NAT type.

    Args:
        local: (ip, port) of our socket.
        mapped: Public (ip, port) reported by each server that replied.
    """
    if not mapped:
        return "blocked"      # no reply: UDP is probably filtered
    if local in mapped:
        return "open"         # no address translation
    if len(mapped) < 2:
        return "unknown"      # two answers are needed for a comparison
    if mapped[0][0] != mapped[1][0]:
        return "multiple_ip"  # the public IP differs between destinations
    return "cone" if mapped[0][1] == mapped[1][1] else "symmetric"


def _local_ip(server: tuple) -> str:
    """Return the local IP used to reach `server` (nothing is sent)."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.connect(server)
        return probe.getsockname()[0]


def detect_nat_type(timeout: float = 2.0) -> str:
    """Query both servers from ONE socket and compare. Blocks; never raises."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(timeout)
            sock.bind(("0.0.0.0", 0))
            mapped, local_ip = [], ""
            for host, port in STUN_SERVERS:
                try:
                    server = (socket.gethostbyname(host), port)
                    local_ip = local_ip or _local_ip(server)
                    mapped.append(_query(sock, server))
                except OSError:  # includes timeouts and DNS errors
                    pass
            return classify((local_ip, sock.getsockname()[1]), mapped)
    except OSError:
        return "unknown"
