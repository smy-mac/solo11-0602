"""Private process fixture. Production CLI has no fault controls."""
import argparse
import array
import os
import socket
import socketserver
from pathlib import Path
import time

from metric_vector_runs.__main__ import Server, serve
from tests.paired_socket import PairedSocket


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('control', type=Path, nargs='?')
    parser.add_argument('--broker-fd', type=int)
    parser.add_argument('--root', required=True)
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--recover', '--recovery', '--corruption-recovery',
                        dest='recover', action='store_true')
    args = parser.parse_args()
    control = args.control
    recovery = args.recover or os.environ.get('MVR_RECOVERY', '').lower() in ('1', 'true', 'yes', 'on')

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

    if args.broker_fd is None:
        serve(args.root, args.port, _test_hook=barrier, recovery=recovery)
    else:
        class PairedServer(Server):
            def __init__(self, port, store):
                import threading
                from metric_vector_runs.__main__ import Handler
                self.store = store
                self.connections = set()
                self.lock = threading.Lock()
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

        serve(args.root, args.port, _test_hook=barrier, _server_factory=PairedServer,
              recovery=recovery)


if __name__ == '__main__':
    main()
