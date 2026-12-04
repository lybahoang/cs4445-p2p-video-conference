# Program to check if your NAT is symmetric or cone
# If cone NAT, NAT traversal are mostly successful
# If symmetric NAT, NAT traversal is unsuccessful.
import os
import socket
import struct

# Send a query to a STUN server to discover public IP and public port
def query_stun(sock, stun_host, stun_port):
  """Sends a STUN Binding Request using an existing socket and parses the public IP/port."""
  MAGIC_COOKIE = 0x2112A442
  tx_id = os.urandom(12)

  # Build and send 20-byte STUN Binding Request
  request = struct.pack("!HHI12s", 0x0001, 0x0000, MAGIC_COOKIE, tx_id)     # struct.pack converts Python values (such as integers, floats, and byte strings) into a compact binary 
  sock.sendto(request, (stun_host, stun_port))

  # Receive response
  data, _ = sock.recvfrom(2048)
  _, _, _, resp_tx_id = struct.unpack("!HHI12s", data[:20])
  if resp_tx_id != tx_id:   # if the response transaction id does not match the request
    raise RuntimeError(f"Transaction ID mismatch from {stun_host}")

  # Parse attributes for XOR-MAPPED-ADDRESS (0x0020)
  pos = 20  # skip the first 20-byte of headers
  while pos < len(data):
    attr_type, attr_len = struct.unpack("!HH", data[pos : pos + 4])
    attr_val = data[pos + 4 : pos + 4 + attr_len]

    if attr_type == 0x0020:     # XOR-MAPPED-ADDRESS
      _, family, xor_port, xor_ip = struct.unpack("!BBHI", attr_val[:8])
      if family == 0x01:  # IPv4
        public_port = xor_port ^ (MAGIC_COOKIE >> 16)
        public_ip = socket.inet_ntoa(struct.pack("!I", xor_ip ^ MAGIC_COOKIE))  # convert ip address into decimal dotted notation
        return public_ip, public_port

    # Advance to next 4-byte aligned attribute
    pos += 4 + ((attr_len + 3) & ~3)

  raise RuntimeError(f"XOR-MAPPED-ADDRESS not found in response from {stun_host}")


def check_nat_type(local_port=54321):
  stun_servers = [
      ("stun.l.google.com", 19302),
      ("stun.cloudflare.com", 3478),
  ]

  # Create ONE socket and reuse it for both queries
  sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
  sock.settimeout(3.0)
  sock.bind(("0.0.0.0", local_port))

  try:
    results = []
    for host, port in stun_servers:
      pub_ip, pub_port = query_stun(sock, host, port)
      results.append((host, pub_ip, pub_port))
      print(f"Via {host:<22} -> {pub_ip}:{pub_port}")

    _, ip1, port1 = results[0]
    _, ip2, port2 = results[1]

    print("-" * 45)
    if ip1 != ip2:
      print("Result: Multi-homed / Carrier-Grade NAT (Public IP changed)")
    elif port1 == port2:
      print("Result: Cone NAT (Consistent port mapping)")
    else:
      print(f"Result: Symmetric NAT (Port changed from {port1} to {port2})")

  except socket.timeout:
    print("Error: STUN request timed out. Check your firewall or internet.")
  except RuntimeError as e:
    print(e)
  finally:
    sock.close()


if __name__ == "__main__":
  check_nat_type(local_port=54321)