import socket, sys, time

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.settimeout(2.0)
target = (sys.argv[1], int(sys.argv[2]))

try:
    for line in sys.stdin:
        t0 = time.perf_counter()
        sock.sendto(line.encode(), target)
        try:
            data, _ = sock.recvfrom(4096)
            rtt_ms = (time.perf_counter() - t0) * 1000
            print(f"[RTT: {rtt_ms:.2f} ms] {data.decode()}", end="")
        except socket.timeout:
            print("[Timeout: packet lost (> 2000 ms)]")
except KeyboardInterrupt:
    print("\nUDP client stopped.")
finally:
    sock.close()