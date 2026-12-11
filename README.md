# Channel Coding — Part 1: Echo Applications

Simple UDP and TCP echo servers and clients in Python (standard library only, Python 3.9+).

## Files

- `udp_echo.py` — UDP echo server and client
- `tcp_echo.py` — TCP echo server and client

## Requirements

- Python 3.9 or newer (no external dependencies)

## Usage

Show full CLI options:

```bash
python3 udp_echo.py --help
python3 udp_echo.py server --help
python3 udp_echo.py client --help

python3 tcp_echo.py --help
python3 tcp_echo.py server --help
python3 tcp_echo.py client --help
```

### UDP Echo

Start the server (default bind is `0.0.0.0`, `-v` enables per-packet debug logs):

```bash
python3 udp_echo.py server 7777
python3 udp_echo.py -v server 7777
```

Run the client (interactive input; finish with `Ctrl-D` on Linux/macOS or `Ctrl-Z` + `Enter` on Windows):

```bash
python3 udp_echo.py client 127.0.0.1 7777
```

Send a single message or redirect a file:

```bash
python3 udp_echo.py client 127.0.0.1 7777 -m "hello"
python3 udp_echo.py client 127.0.0.1 7777 < input.txt > out_udp.txt
```

Connect to a server in another IP network (e.g., lab setup):

```bash
python3 udp_echo.py client 10.33.22.208 7777
```

Test interoperability with `ncat`:

```bash
ncat -u 127.0.0.1 7777
```

### TCP Echo

Start the server (default bind is `0.0.0.0`, `-v` enables per-message debug logs):

```bash
python3 tcp_echo.py server 7777
python3 tcp_echo.py -v server 7777
```

Run the client (interactive input; finish with `Ctrl-D` on Linux/macOS or `Ctrl-Z` + `Enter` on Windows):

```bash
python3 tcp_echo.py client 127.0.0.1 7777
```

Send a single message or redirect a file:

```bash
python3 tcp_echo.py client 127.0.0.1 7777 -m "hello"
python3 tcp_echo.py client 127.0.0.1 7777 < input.txt > out_tcp.txt
cat input.txt | python3 tcp_echo.py client 10.33.22.208 7777 > out_tcp.txt
```

Test interoperability with `ncat`:

```bash
ncat 127.0.0.1 7777
```

## CLI Options

- `-v`, `--verbose` — enable `DEBUG` logs (place before `server` or `client`)
- `--bind IP` — local IP address for `server` (default: `0.0.0.0`)
- `--timeout SEC` — socket timeout for `client` in seconds (default: `2.0` for UDP, `5.0` for TCP)
- `-m`, `--message TEXT` — send a single UTF-8 message instead of reading `stdin`

## Notes

- Logs and transfer summaries go to `stderr`; echoed data goes to `stdout` so file redirection and pipelines stay clean.
- Stop servers gracefully with `Ctrl-C` (`SIGINT`) to print a short transfer summary before exit.
- Exit codes:
  - `0` — success
  - `1` — socket / OS error
  - `2` — CLI argument error
  - `130` — interrupted by `SIGINT` (`Ctrl-C`)