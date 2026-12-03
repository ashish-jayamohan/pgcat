"""A TCP forwarder between pgcat and one shard, which can cut the network on
command: the nemesis's partitions.

    python forwarder.py LISTEN_PORT TARGET_PORT CONTROL_PORT

It forwards every connection to LISTEN_PORT on to TARGET_PORT (on
127.0.0.1), and takes commands on CONTROL_PORT, one per line, each answered
with one line:

    blackhole        stop forwarding, both ways, and keep the connections
                     open: what is sent waits, as TCP does in a partition
    heal             forward again, what waited first; disarm
    drop             close every connection: pgcat loses what it sent, the
                     shard gets what it was sent so far, then EOF
    arm TEXT ACTION  once a statement TEXT has passed to the shard, whole or
                     up to its quoted name (`COMMIT` is not `COMMIT PREPARED
                     'x'`), `blackhole` or `drop`, before any reply can pass
    wait SECONDS     answers `triggered` once the armed TEXT has passed,
                     or `timeout`
    matched          the message that had the armed TEXT, its printable
                     characters
    status           how many connections, and whether forwarding
"""

import socket
import sys
import threading

CHUNK = 65536


def armed_in(text, data):
    """Whether `data` has the statement `text`: a query ends with a 0 byte."""
    return text + b"\0" in data or text + b" '" in data


class Connection:
    def __init__(self, client, server):
        self.client = client
        self.server = server
        # Cut: nothing more passes either way.
        self.cut = False

    def close(self):
        self.cut = True
        for sock, how in ((self.server, socket.SHUT_WR), (self.client, socket.SHUT_RDWR)):
            try:
                sock.shutdown(how)
            except OSError:
                pass
        self.client.close()


class Forwarder:
    def __init__(self, target_port):
        self.target_port = target_port
        self.lock = threading.Lock()
        self.connections = set()
        self.flowing = threading.Event()
        self.flowing.set()
        self.armed = None
        self.triggered = threading.Event()
        self.matched = b""

    def accept(self, client):
        try:
            server = socket.create_connection(("127.0.0.1", self.target_port))
        except OSError:
            client.close()
            return
        for sock in (client, server):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        connection = Connection(client, server)
        with self.lock:
            self.connections.add(connection)
        threading.Thread(target=self.pump, args=(connection, client, server, True), daemon=True).start()
        threading.Thread(target=self.pump, args=(connection, server, client, False), daemon=True).start()

    def pump(self, connection, source, sink, to_server):
        try:
            while True:
                data = source.recv(CHUNK)
                if not data:
                    break
                while not self.flowing.wait(0.1):
                    if connection.cut:
                        break
                if connection.cut:
                    # A cut connection's server side is read to its end, so
                    # that the shard keeps what it got.
                    continue
                if to_server and self.armed and armed_in(self.armed[0], data):
                    self.trigger(data, sink)
                    continue
                sink.sendall(data)
        except OSError:
            pass
        finally:
            connection.close()
            if not to_server:
                connection.server.close()
                with self.lock:
                    self.connections.discard(connection)

    def trigger(self, data, server):
        """Passes `data`, which has the armed text, to the shard, and cuts as
        armed before the shard can answer."""
        _, action = self.armed
        self.armed = None
        self.matched = data
        if action == "blackhole":
            self.flowing.clear()
            server.sendall(data)
        else:
            with self.lock:
                for connection in self.connections:
                    connection.cut = True
            server.sendall(data)
            self.drop()
        self.triggered.set()

    def drop(self):
        with self.lock:
            connections = list(self.connections)
        for connection in connections:
            connection.close()

    def command(self, line):
        words = line.split()
        if not words:
            return "error: empty"
        match words[0]:
            case "blackhole":
                self.flowing.clear()
            case "heal":
                self.armed = None
                self.flowing.set()
            case "drop":
                self.drop()
            case "arm" if len(words) >= 3 and words[-1] in ("blackhole", "drop"):
                self.triggered.clear()
                self.armed = (" ".join(words[1:-1]).encode(), words[-1])
            case "wait" if len(words) == 2:
                return "triggered" if self.triggered.wait(float(words[1])) else "timeout"
            case "matched":
                return "".join(c if c.isprintable() else " " for c in self.matched.decode("latin-1"))
            case "status":
                with self.lock:
                    count = len(self.connections)
                state = "flowing" if self.flowing.is_set() else "blackhole"
                return f"{count} connections {state} armed={self.armed is not None}"
            case _:
                return f"error: unknown command {line!r}"
        return "ok"


def listen(port):
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", port))
    sock.listen(256)
    return sock


def serve(sock, handle):
    while True:
        connection, _ = sock.accept()
        threading.Thread(target=handle, args=(connection,), daemon=True).start()


def control(forwarder, sock):
    with sock, sock.makefile("rw") as stream:
        for line in stream:
            stream.write(forwarder.command(line.strip()) + "\n")
            stream.flush()


def main(listen_port, target_port, control_port):
    forwarder = Forwarder(target_port)
    controls = listen(control_port)
    clients = listen(listen_port)
    commands = threading.Thread(target=serve, args=(controls, lambda sock: control(forwarder, sock)), daemon=True)
    commands.start()
    print(f"forwarding 127.0.0.1:{listen_port} to :{target_port}, control on :{control_port}", flush=True)
    serve(clients, forwarder.accept)


if __name__ == "__main__":
    main(*map(int, sys.argv[1:4]))
