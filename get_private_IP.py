import socket

hostname = socket.gethostname()
private_ip = socket.gethostbyname(hostname)

print("Hostname:", hostname)
print("Private IP:", private_ip)