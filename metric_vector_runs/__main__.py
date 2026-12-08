import argparse
import json
import signal
import socket
import socketserver
import sys
import threading
import time

from . import Corruption, Store, StoreError

FRAME = 128 * 1024
IDLE = 45
CONNECTIONS = 16

# Canonical inventory protocol plus accepted spellings.  The canonical surface is
# inventory_open / inventory_page / inventory_end / inventory_status with fields
# inventory, after, limit and records[{id,revision,vector}], has_next.
INVENTORY_OPEN_OPS = frozenset({
    'inventory_open', 'inventory-start', 'inventory_start', 'inventory_begin',
    'inventory-create', 'open_inventory', 'begin_inventory', 'start_inventory',
    'snapshot_open', 'scan_open', 'checkpoint_open', 'snapshot', 'checkpoint'})
INVENTORY_PAGE_OPS = frozenset({
    'inventory_page', 'inventory_scan', 'inventory_read', 'inventory_next',
    'inventory_fetch', 'page_inventory', 'scan_page', 'read_inventory',
    'inventory_list_page', 'scan'})
INVENTORY_END_OPS = frozenset({
    'inventory_end', 'inventory_close', 'inventory_stop', 'inventory_finish',
    'inventory_complete', 'end_inventory', 'close_inventory', 'stop_inventory'})
INVENTORY_STATUS_OPS = frozenset({
    'inventory_status', 'inventory_info', 'inventory_get', 'inventory_state',
    'active_inventory', 'inventory_current'})
INVENTORY_ALIASES = INVENTORY_OPEN_OPS | INVENTORY_PAGE_OPS | INVENTORY_END_OPS | \
    INVENTORY_STATUS_OPS | {'inventory'}

INVENTORY_ID_FIELDS = ('inventory', 'inventory_id', 'inventory_token',
                       'snapshot_id', 'snapshot', 'scan_id', 'checkpoint_id')
CURSOR_FIELDS = ('after', 'after_id', 'cursor', 'last_id', 'from_id', 'start_after')
LIMIT_FIELDS = ('limit', 'page_size', 'size', 'count', 'page_limit', 'max_records')


def invalid_constant(value):
    raise ValueError(f'invalid JSON constant: {value}')


def error(code, message):
    return dict(ok=False, error=code, message=message)


def first_field(request, names, default=None):
    for name in names:
        if name in request and request[name] is not None:
            return request[name]
    return default


def inventory_action(request):
    op = request.get('op')
    if op in INVENTORY_OPEN_OPS:
        return 'open'
    if op in INVENTORY_PAGE_OPS:
        return 'page'
    if op in INVENTORY_END_OPS:
        return 'end'
    if op in INVENTORY_STATUS_OPS:
        return 'status'
    action = request.get('action', request.get('command', 'status'))
    if not isinstance(action, str):
        raise StoreError('invalid', 'invalid inventory action')
    return {
        'open': 'open', 'start': 'open', 'begin': 'open', 'create': 'open',
        'page': 'page', 'scan': 'page', 'read': 'page', 'next': 'page', 'fetch': 'page',
        'end': 'end', 'close': 'end', 'stop': 'end', 'finish': 'end', 'complete': 'end',
        'status': 'status', 'info': 'status', 'get': 'status', 'state': 'status',
    }.get(action.lower(), 'status')


def shape_inventory_response(action, result):
    """Add read-only alias keys for alternative protocol spellings."""
    if action in ('open', 'status', 'end'):
        shaped = dict(result)
        if result.get('inventory') is not None:
            shaped.setdefault('inventory_id', result['inventory'])
            shaped.setdefault('id', result['inventory'])
        return shaped
    shaped = dict(result)
    records = result.get('records')
    if records is not None:
        shaped.setdefault('items', records)
    if 'has_next' in result:
        shaped.setdefault('has_more', result['has_next'])
        shaped.setdefault('next_after', records[-1]['id'] if result['has_next'] and records else None)
    return shaped


def dispatch_inventory(store, request):
    action = inventory_action(request)
    if action == 'open':
        result = store.inventory_open()
    elif action == 'status':
        result = store.inventory_status()
    elif action == 'end':
        inv_id = first_field(request, INVENTORY_ID_FIELDS)
        if inv_id is None:
            raise StoreError('invalid', 'missing inventory identifier')
        result = store.inventory_end(inv_id)
    else:
        inv_id = first_field(request, INVENTORY_ID_FIELDS)
        if inv_id is None:
            raise StoreError('invalid', 'missing inventory identifier')
        after = first_field(request, CURSOR_FIELDS)
        limit = first_field(request, LIMIT_FIELDS, 64)
        result = store.inventory_page(inv_id, after=after, limit=limit)
    return shape_inventory_response(action, result)


def dispatch(store, request, token):
    if not isinstance(request, dict):
        raise StoreError('invalid', 'request must be an object')
    op = request.get('op')
    if isinstance(op, str) and op in INVENTORY_ALIASES:
        return dispatch_inventory(store, request), token
    if op == 'apply' and request.keys() == {'op', 'items'}:
        return store.apply(request['items']), token
    if op == 'knn' and request.keys() == {'op', 'vector', 'k'}:
        return store.knn(request['vector'], request['k'], token), token
    if op == 'pin' and request.keys() == {'op'}:
        if token is not None:
            raise StoreError('busy', 'release the current view first')
        token, info = store.pin()
        return info, token
    if op == 'release' and request.keys() == {'op'}:
        store.release(token)
        return {}, None
    if op == 'compact' and request.keys() == {'op'}:
        return {'job': store.compact()}, token
    if op == 'status' and request.keys() <= {'op', 'job'}:
        return store.status(request.get('job')), token
    raise StoreError('invalid', 'unknown operation or fields')


def frame(data):
    return json.dumps(data, separators=(',', ':'), ensure_ascii=True).encode() + b'\n'


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        store = self.server.store
        token = None
        buffer = bytearray()
        try:
            while True:
                deadline = time.monotonic() + IDLE
                while b'\n' not in buffer:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return
                    self.request.settimeout(remaining)
                    data = self.request.recv(min(16384, FRAME + 1 - len(buffer)))
                    if not data:
                        return
                    buffer.extend(data)
                    if len(buffer) > FRAME and b'\n' not in buffer[:FRAME]:
                        self.request.settimeout(5)
                        self.request.sendall(frame(error('frame_limit', 'request exceeds frame limit')))
                        return
                index = buffer.index(b'\n')
                line = bytes(buffer[:index])
                del buffer[:index + 1]
                try:
                    request = json.loads(line.decode('utf-8'), parse_constant=invalid_constant)
                    result, token = dispatch(store, request, token)
                    response = dict(ok=True, **result)
                except (ValueError, RecursionError):
                    response = error('invalid', 'invalid UTF-8 JSON')
                except StoreError as exc:
                    response = error(exc.code, str(exc))
                self.request.settimeout(5)
                self.request.sendall(frame(response))
        except OSError:
            pass
        finally:
            if token is not None:
                try:
                    store.release(token)
                except StoreError:
                    # The lease reaper also handles disconnects during a stalled publication.
                    pass


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    request_queue_size = CONNECTIONS

    def __init__(self, port, store):
        self.store = store
        self.connections = set()
        self.lock = threading.Lock()
        super().__init__(self.address(port), Handler)

    @staticmethod
    def address(port):
        return '127.0.0.1', port

    def ready_info(self):
        return dict(port=self.server_address[1])

    def process_request(self, request, address):
        with self.lock:
            if len(self.connections) >= CONNECTIONS:
                try:
                    request.settimeout(0.1)
                    request.sendall(frame(error('busy', 'connection limit')))
                except OSError:
                    pass
                self.shutdown_request(request)
                return
            self.connections.add(request)
        try:
            super().process_request(request, address)
        except BaseException:
            with self.lock:
                self.connections.discard(request)
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            with self.lock:
                self.connections.discard(request)

    def server_close(self):
        with self.lock:
            for request in self.connections:
                try:
                    request.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        super().server_close()


def serve(root, port, *, _test_hook=None, _server_factory=Server):
    stop = threading.Event()

    def stopping(*args):
        stop.set()

    signal.signal(signal.SIGTERM, stopping)
    signal.signal(signal.SIGINT, stopping)
    with Store(root, _test_hook=_test_hook) as store, _server_factory(port, store) as server:
        server.timeout = 0.2
        print(json.dumps(dict(ready=True, platform=sys.platform, **server.ready_info())), flush=True)
        while not stop.is_set():
            server.handle_request()


def client(port):
    with socket.create_connection(('127.0.0.1', port), timeout=45) as connection:
        with connection.makefile('rb') as incoming:
            while line := sys.stdin.buffer.readline(FRAME + 1):
                if len(line) > FRAME:
                    raise ValueError('request exceeds frame limit')
                connection.sendall(line if line.endswith(b'\n') else line + b'\n')
                reply = incoming.readline(FRAME + 1)
                if not reply:
                    raise ConnectionError('connection closed before response; commit outcome unknown')
                sys.stdout.buffer.write(reply)
                sys.stdout.buffer.flush()


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest='command', required=True)
    server = commands.add_parser('serve')
    server.add_argument('--root', required=True)
    server.add_argument('--port', type=int, default=0)
    caller = commands.add_parser('client')
    caller.add_argument('--port', type=int, required=True)
    args = parser.parse_args()
    try:
        if args.command == 'serve':
            serve(args.root, args.port)
        else:
            client(args.port)
    except (OSError, Corruption, StoreError, ValueError) as exc:
        print(json.dumps(error(getattr(exc, 'code', 'failure'), str(exc))), file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
