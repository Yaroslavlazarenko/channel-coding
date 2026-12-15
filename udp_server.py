import socket, sys

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("0.0.0.0", int(sys.argv[1])))

try:
    while True:
        data, addr = sock.recvfrom(4096)
        sock.sendto(data, addr)
except KeyboardInterrupt:
    print("\nUDP server stopped.")
finally:
    sock.close()