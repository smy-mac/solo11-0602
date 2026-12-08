"""Private process fixture. Production CLI has no fault controls."""
import argparse
import array
import contextvars
import json
import os
import socket
import socketserver
from pathlib import Path
import threading
import time

from metric_vector_runs.__main__ import Server, Handler, dispatch, frame, serve
from metric_vector_runs import StoreError
from tests.paired_socket import PairedSocket

# Operation context used by the write/fsync wrappers.  Replays never enter a
# wrapped writer, so their counters stay at zero.
IO_TAG = contextvars.ContextVar('mvr_io_tag', default='background')
FRAME_LIMIT = 128 * 1024
IDLE = 45


def instrument_store(store, events_path, lock):
    original_build = store._build
    original_write_ledger = store._write_ledger
    original_manifest = store._manifest

    def emit(kind):
        entry = dict(kind=kind, tag=IO_TAG.get(), time_ns=time.monotonic_ns())
        with lock:
            with events_path.open('a', encoding='utf-8') as file:
                file.write(json.dumps(entry) + '\n')

    def counted_build(rows, level, upper):
        emit('managed_write')
        return original_build(rows, level, upper)

    def counted_ledger(state):
        emit('managed_write')
        return original_write_ledger(state)

    def counted_manifest(view, ledger_ref):
        emit('managed_write')
        return original_manifest(view, ledger_ref)

    store._build = counted_build
    store._write_ledger = counted_ledger
    store._manifest = counted_manifest
    real_fsync = os.fsync

    def counted_fsync(fd):  # deliberate test-only replacement
        emit('durable_sync')
        return real_fsync(fd)

    os.fsync = counted_fsync
    return store


def make_tagged_handler(events_path, lock):
    class TaggedHandler(socketserver.BaseRequestHandler):
        def handle(self):
            store = self.server.store
            view_token = None
            buffer = bytearray()
            try:
                while True:
                    deadline = time.monotonic() + IDLE
                    while b'\n' not in buffer:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return
                        self.request.settimeout(remaining)
                        data = self.request.recv(min(16384, FRAME_LIMIT + 1 - len(buffer)))
                        if not data:
                            return
                        buffer.extend(data)
                        if len(buffer) > FRAME_LIMIT and b'\n' not in buffer[:FRAME_LIMIT]:
                            self.request.settimeout(5)
                            self.request.sendall(
                                frame(dict(ok=False, error='frame_limit',
                                           message='request exceeds frame limit')))
                            return
                    index = buffer.index(b'\n')
                    line = bytes(buffer[:index])
                    del buffer[:index + 1]
                    try:
                        request = json.loads(line.decode('utf-8'))
                        if isinstance(request, dict) and request.get('producer') is not None:
                            tag = f"{request.get('op')}:{request.get('producer')}:{request.get('batch')}"
                        else:
                            tag = request.get('op', 'request') if isinstance(request, dict) else 'request'
                        token = IO_TAG.set(tag)
                        try:
                            result, view_token = dispatch(store, request, view_token)
                            response = dict(ok=True, **result)
                        finally:
                            IO_TAG.reset(token)
                    except (ValueError, RecursionError):
                        response = dict(ok=False, error='invalid', message='invalid UTF-8 JSON')
                    except StoreError as exc:
                        response = dict(ok=False, error=exc.code, message=str(exc))
                    self.request.settimeout(5)
                    self.request.sendall(frame(response))
            except OSError:
                pass
            finally:
                if view_token is not None:
                    try:
                        store.release(view_token)
                    except StoreError:
                        pass

    return TaggedHandler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('control', type=Path, nargs='?')
    parser.add_argument('--broker-fd', type=int)
    parser.add_argument('--events', type=Path)
    parser.add_argument('--max-connections', type=int, default=16)
    parser.add_argument('--root', required=True)
    parser.add_argument('--port', type=int, required=True)
    args = parser.parse_args()
    control = args.control

    def barrier(operation, phase):
        if control is None:
            return
        arm = control / f'{operation}-{phase}'
        if not arm.exists():
            return
        arm.unlink()
        pending = control / 'hit.tmp'
        pending.write_text(f'{operation}-{phase}')
        pending.replace(control / 'hit')
        deadline = time.monotonic() + 20
        while not (control / 'resume').exists():
            if time.monotonic() >= deadline:
                raise OSError('test barrier expired')
            time.sleep(0.005)
        (control / 'resume').unlink()

    if args.events is None:
        if args.broker_fd is None:
            serve(args.root, args.port, _test_hook=barrier,
                  _max_connections=args.max_connections)
        else:
            class PairedServer(Server):
                def __init__(self, port, store, max_connections=16):
                    self.store = store
                    self.connections = set()
                    self.lock = threading.Lock()
                    self.max_connections = max_connections
                    self.request_queue_size = max_connections
                    socketserver.BaseServer.__init__(self, args.broker_fd, Handler)
                    self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM, 0, fileno=args.broker_fd)

                def get_request(self):
                    descriptors = array.array('i')
                    _, messages, _, _ = self.socket.recvmsg(1, socket.CMSG_SPACE(descriptors.itemsize))
                    for level, kind, data in messages:
                        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                            descriptors.frombytes(data[:descriptors.itemsize])
                    if len(descriptors) != 1:
                        raise OSError('expected one socket descriptor')
                    return PairedSocket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=descriptors[0]), None

                def ready_info(self):
                    return dict(port='socketpair')

            serve(args.root, args.port, _test_hook=barrier, _server_factory=PairedServer)
        return

    # Instrumented run with managed-write and durable-sync event counters.
    lock = threading.Lock()
    events_path = args.events
    handler_class = make_tagged_handler(events_path, lock)

    def factory(port, store, max_connections=16):
        instrument_store(store, events_path, lock)
        if args.broker_fd is None:
            server = EventServer(port, store, handler_class,
                                 max_connections=max_connections)
            return server

        class PairedEventServer(EventServer):
            def __init__(self, port, store):
                super().__init__(port, store, handler_class,
                                 max_connections=max_connections)
                socketserver.BaseServer.__init__(self, args.broker_fd, handler_class)
                self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM, 0, fileno=args.broker_fd)
            def get_request(self):
                descriptors = array.array('i')
                _, messages, _, _ = self.socket.recvmsg(1, socket.CMSG_SPACE(descriptors.itemsize))
                for level, kind, data in messages:
                    if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                        descriptors.frombytes(data[:descriptors.itemsize])
                if len(descriptors) != 1:
                    raise OSError('expected one socket descriptor')
                return PairedSocket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=descriptors[0]), None

            def ready_info(self):
                return dict(port='socketpair')

        return PairedEventServer(port, store)

    serve(args.root, args.port, _test_hook=barrier, _server_factory=factory,
          _max_connections=args.max_connections)


class EventServer(Server):
    def __init__(self, port, store, handler_class, max_connections=16):
        self.store = store
        self.connections = set()
        self.lock = threading.Lock()
        self.max_connections = max_connections
        self.request_queue_size = max_connections
        socketserver.BaseServer.__init__(self, ('127.0.0.1', port), handler_class)
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Replicate socketserver.TCPServer binding without going through its __init__.
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_bind()
        self.server_activate()


if __name__ == '__main__':
    main()
