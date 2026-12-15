import socket, sys, time

sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
target = (sys.argv[1], int(sys.argv[2]))

t0 = time.perf_counter()
sock.connect(target)
handshake_ms = (time.perf_counter() - t0) * 1000
print(f"[TCP Handshake RTT: {handshake_ms:.2f} ms]")

try:
    for line in sys.stdin:
        t0 = time.perf_counter()
        sock.sendall(line.encode())
        data = sock.recv(4096)
        if not data:
            print("[Server closed connection]")
            break
        rtt_ms = (time.perf_counter() - t0) * 1000
        print(f"[RTT: {rtt_ms:.2f} ms] {data.decode()}", end="")
except KeyboardInterrupt:
    print("\nTCP client stopped.")
finally:
    sock.close()