"""Socket-pair adapter for environments that deny bind and sendto syscalls."""
import select
import socket
import time


class PairedSocket(socket.socket):
    def sendall(self, data):
        timeout = self.gettimeout()
        deadline = None if timeout is None else time.monotonic() + timeout
        data = memoryview(data)
        while data:
            remaining = None if deadline is None else max(0, deadline - time.monotonic())
            if not select.select([], [self], [], remaining)[1]:
                raise TimeoutError('paired socket send deadline')
            try:
                size = self.sendmsg([data])
            except BlockingIOError:
                continue
            if not size:
                raise ConnectionError('paired socket closed')
            data = data[size:]
