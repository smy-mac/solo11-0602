"""Local process control shared by acceptance tests and the workload."""
import array
import json
import os
import selectors
import signal
import socket
import subprocess
import sys
import time

from tests.paired_socket import PairedSocket

PYTHON = sys.executable or os.readlink("/proc/self/exe")
COMMAND = [PYTHON, '-B', '-m', 'metric_vector_runs', 'serve']

BROKERS = {}


class Service:
    def __init__(self, root, *, instrument=None, events=None, limits=None, max_connections=None):
        paired = os.environ.get('MVR_VERIFY_TRANSPORT') == 'socketpair'
        source, target = socket.socketpair(type=socket.SOCK_DGRAM) if paired else (None, None)
        self.command = COMMAND if instrument is None and events is None and not paired else [
            PYTHON, '-B', '-m', 'tests.fault_service']
        if instrument is not None:
            self.command = [*self.command, str(instrument)]
        descriptors = ()
        if target is not None:
            descriptors = (target.fileno(),)
            self.command = [*self.command, '--broker-fd', str(descriptors[0])]
        if events is not None:
            self.command = [*self.command, '--events', str(events)]
        if max_connections is not None and (instrument is not None or events is not None or paired):
            self.command = [*self.command, '--max-connections', str(max_connections)]
        self.command = [*self.command, '--root', str(root), '--port', '0']
        self.stderr = root.parent / f'{root.name}-{time.monotonic_ns()}.stderr'
        self.stdout = self.stderr.with_suffix('.stdout')
        self.preexec = self._restrict(limits) if limits else None
        try:
            with self.stderr.open('wb') as err, self.stdout.open('wb') as out:
                self.process = subprocess.Popen(self.command, stdout=out, stderr=err,
                                                pass_fds=descriptors,
                                                preexec_fn=self.preexec)
        except BaseException:
            if source is not None:
                source.close()
            raise
        finally:
            if target is not None:
                target.close()
        self.pid = self.process.pid
        if source is not None:
            BROKERS[self.pid] = source
        self.status = None

    @staticmethod
    def _restrict(limits):
        cpus = limits.get('cpus')
        memory_mib = limits.get('memory_mib')
        nproc = limits.get('nproc')

        def apply_limits():
            import resource
            if memory_mib is not None and sys.platform == 'linux':
                cap = memory_mib * 1024**2
                resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
            if cpus is not None and hasattr(os, 'sched_setaffinity'):
                os.sched_setaffinity(0, set(range(min(cpus, os.cpu_count() or 1))))
            # The PID ceiling is enforced cgroup-wide (pids.max); a per-UID
            # RLIMIT_NPROC would double-count the harness and shell processes.
            # Leave nproc documented in the drill report rather than applied here.

        return apply_limits

    def ready(self):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with self.stdout.open('rb') as file:
                line = file.readline()
            if line.endswith(b'\n'):
                self.info = json.loads(line)
                if not self.info['ready']:
                    raise RuntimeError(self.info)
                self.port = self.pid if self.info['port'] == 'socketpair' else self.info['port']
                return self
            if self.stderr.stat().st_size:
                raise RuntimeError(self.stderr.read_text())
            time.sleep(0.01)
        raise TimeoutError('service did not become ready')

    def reap(self, timeout=15):
        deadline = time.monotonic() + timeout
        while self.status is None:
            pid, status, usage = os.wait4(self.pid, os.WNOHANG)
            if pid == self.pid:
                self.status = self.process.returncode = os.waitstatus_to_exitcode(status)
                self.rss = usage.ru_maxrss
                broker = BROKERS.pop(self.pid, None)
                if broker is not None:
                    broker.close()
                break
            if time.monotonic() >= deadline:
                raise TimeoutError('service did not exit')
            time.sleep(0.01)
        return self.status

    def alive(self):
        if self.status is not None:
            return False
        try:
            pidfd = os.pidfd_open(self.pid, 0)
        except OSError:
            return False
        os.close(pidfd)
        return True

    def stop(self, sig=signal.SIGTERM):
        if self.alive():
            try:
                os.kill(self.pid, sig)
            except ProcessLookupError:
                pass
            try:
                self.reap(6)
            except TimeoutError:
                os.kill(self.pid, signal.SIGKILL)
                self.reap(3)
                raise
        elif self.status is None:
            # Reap a process another test path already killed (e.g. SIGKILL).
            self.reap(3)
        return self.status

    def __enter__(self):
        try:
            return self.ready()
        except BaseException:
            self.stop()
            raise

    def __exit__(self, *exc):
        self.stop()

    def logs(self):
        return dict(command=self.command, stdout=self.stdout.read_text(),
                    stderr=self.stderr.read_text(), pid=self.pid, exit_status=self.status)


class Peer:
    def __init__(self, port):
        if port in BROKERS:
            local, remote = socket.socketpair()
            self.socket = PairedSocket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=local.detach())
            with remote:
                BROKERS[port].sendmsg([b'c'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                               array.array('i', [remote.fileno()]))])
            self.socket.settimeout(12)
        else:
            self.socket = socket.create_connection(('127.0.0.1', port), timeout=12)
        self.file = self.socket.makefile('rb')

    def call(self, op, **values):
        return self.raw(json.dumps(dict(op=op, **values)).encode() + b'\n')

    def raw(self, data):
        return self.exchange(data)[2]

    def exchange(self, data):
        start = time.monotonic_ns()
        self.socket.sendall(data)
        line = self.file.readline(128 * 1024 + 1)
        end = time.monotonic_ns()
        if not line.endswith(b'\n'):
            raise ConnectionError('complete response missing')
        return start, end, json.loads(line)

    def ok(self, op, **values):
        reply = self.call(op, **values)
        if not reply['ok']:
            raise AssertionError(reply)
        return reply

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.file.close()
        self.socket.close()


def wait_for(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while not (result := predicate()):
        if time.monotonic() >= deadline:
            raise TimeoutError('condition did not become true')
        time.sleep(0.01)
    return result


def read_pipe(connection, timeout):
    with selectors.DefaultSelector() as selector:
        selector.register(connection, selectors.EVENT_READ)
        if not selector.select(timeout):
            raise TimeoutError('workload peer missed deadline')
    return connection.recv()


def put(key, value):
    return dict(op='put', id=key, vector=value)


def delete(key):
    return dict(op='delete', id=key)


class Oracle:
    def __init__(self):
        self.rows = {}
        self.upper = 0

    def apply(self, items, reply):
        assert reply['first_revision'] == self.upper + 1, reply
        for item in items:
            self.upper += 1
            if item['op'] == 'put':
                self.rows[item['id']] = self.upper, item['vector']
            else:
                self.rows.pop(item['id'], None)
        assert reply['last_revision'] == self.upper, reply

    def check(self, reply, query, k):
        expected = sorted((sum((query[i] - value[i]) ** 2 for i in range(16)), key, revision)
                          for key, (revision, value) in self.rows.items())[:k]
        actual = [(row['distance'], row['id'], row['revision']) for row in reply['neighbors']]
        assert reply['upper'] == self.upper, (reply, self.upper)
        assert actual == expected, (actual, expected)
