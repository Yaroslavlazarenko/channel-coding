# Channel Coding — Part 1: Echo Applications

Simple UDP and TCP echo servers and clients in Python (standard library only, Python 3.9+).

## Files

- `udp_echo.py` — UDP echo server and client
- `tcp_echo.py` — TCP echo server and client

## Usage

Show full CLI options:

```bash
python3 udp_echo.py --help
python3 tcp_echo.py --help
```

### UDP Echo

Start the server (default bind is `0.0.0.0`):

```bash
python3 udp_echo.py server 7777
```

Run the client (interactive input, finish with `Ctrl-D` or `Ctrl-C`):

```bash
python3 udp_echo.py client 127.0.0.1 7777
```

Send a redirected file or single message:

```bash
python3 udp_echo.py client 127.0.0.1 7777 < input.txt > echoed.txt
python3 udp_echo.py client 127.0.0.1 7777 -m "hello"
```

Test against `ncat`:

```bash
ncat -u 127.0.0.1 7777
```

### TCP Echo

Start the server (default bind is `0.0.0.0`):

```bash
python3 tcp_echo.py server 7777
```

Run the client (interactive input, finish with `Ctrl-D` or `Ctrl-C`):

```bash
python3 tcp_echo.py client 127.0.0.1 7777
```

Send a redirected file or single message:

```bash
python3 tcp_echo.py client 127.0.0.1 7777 < input.txt > echoed.txt
python3 tcp_echo.py client 127.0.0.1 7777 -m "hello"
```

Test against `ncat`:

```bash
ncat 127.0.0.1 7777
```

## Notes

- Logs go to `stderr` (`-q` for warnings only, `-vv` for per-packet debug logs); echoed data goes to `stdout`.
- Stop servers with `Ctrl-C` (`SIGINT`) to print a short transfer summary and exit cleanly.
- Exit codes: `0` success, `1` socket/OS error, `2` CLI error, `130` interrupted by `SIGINT`.
