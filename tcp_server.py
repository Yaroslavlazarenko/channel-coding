import socket, sys

sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
sock.bind(("0.0.0.0", int(sys.argv[1])))
sock.listen(1)

try:
    while True:
        conn, addr = sock.accept()
        with conn:
            while data := conn.recv(4096):
                conn.sendall(data)
except KeyboardInterrupt:
    print("\nTCP server stopped.")
finally:
    sock.close()