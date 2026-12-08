"""Fixed input and a barrier-controlled three-process workload."""
import json
import math
import multiprocessing
import os
import random
import sys
import time
import traceback

from tools.harness import Oracle, Peer, Service, delete, put, read_pipe

SEED = 91703
PLAN = {'waves': 24, 'writes_per_wave': 4, 'items_per_batch': 16,
        'readers': 2, 'queries_per_reader_per_wave': 4, 'k': 10,
        'early': 'pin; release competing writer and query; query twice; repeat first after writes and planned compaction',
        'late': 'pin after writes and planned compaction; run four queries',
        'compaction': 'every fourth wave, require publication after the wave starts'}


def fixed_input():
    rng = random.Random(SEED)

    def sample(cluster):
        return [cluster * 4000 + rng.randint(-80, 80) for _ in range(16)]

    initial = [put(i, sample(i // 256)) for i in range(2048)]
    initial[0] = put(0, [-1000, 2000] + [0] * 14)
    initial[255] = put(255, [1000, 2000] + [0] * 14)
    waves = []
    for wave in range(24):
        keys = rng.sample([i for i in range(1, 2048) if i != 255], 32)
        a, b = keys[:16], keys[16:]
        writes = [[put(i, sample((i // 256 + 1) % 8)) for i in a],
                  [delete(i) for i in b], [put(i, sample(i // 256)) for i in b],
                  [put(i, sample((i // 256 + 3) % 8)) for i in a]]
        queries = [[0, 2000] + [0] * 14 if wave == 0 else sample(wave % 8), sample((wave + 3) % 8),
                   sample((wave + 5) % 8), sample((wave + 1) % 8)]
        waves.append(dict(writes=writes, early=queries[:3] + queries[:1], late=queries))
    return dict(seed=SEED, plan=PLAN, initial=[initial[i:i+64] for i in range(0, 2048, 64)], waves=waves)


def client_process(pipe, port, logfile):
    with logfile.open('wb') as output:
        sys.stdout.flush()
        sys.stderr.flush()
        os.dup2(output.fileno(), 1)
        os.dup2(output.fileno(), 2)
        sys.stdout = open(1, 'w', encoding='utf-8', closefd=False, buffering=1)
        sys.stderr = open(2, 'w', encoding='utf-8', closefd=False, buffering=1)
        try:
            with Peer(port) as peer:
                pipe.send(('ok', None))
                while (command := pipe.recv()) is not None:
                    op, arguments = command
                    def request(op, values):
                        line = json.dumps(dict(op=op, **values)).encode() + b'\n'
                        result = peer.exchange(line)
                        if not result[2]['ok']:
                            raise AssertionError(result[2])
                        return result

                    if op == 'write_wave':
                        result = [request('apply', {'items': items}) for items in arguments['batches']]
                    else:
                        result = request(op, arguments)
                    pipe.send(('ok', result))
        except EOFError:
            return
        except Exception:
            detail = traceback.format_exc()
            print(detail, file=sys.stderr, flush=True)
            pipe.send(('error', detail))
            raise
        finally:
            pipe.close()


class Worker:
    def __init__(self, context, port, logfile):
        self.pipe, child = context.Pipe()
        self.logfile = logfile
        self.process = context.Process(target=client_process, args=(child, port, logfile))
        self.process.start()
        child.close()

    def send(self, op, **arguments):
        self.pipe.send((op, arguments))

    def receive(self, deadline):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('mixed phase exceeded 90 seconds')
        status, result = read_pipe(self.pipe, remaining)
        if status != 'ok':
            raise RuntimeError(result)
        return result

    def stop(self):
        try:
            self.pipe.send(None)
        except (BrokenPipeError, OSError):
            pass
        self.pipe.close()
        self.process.join(1)
        if self.process.is_alive():
            self.process.kill()
            self.process.join(3)
        return dict(pid=self.process.pid, exit_status=self.process.exitcode,
                    combined_output=self.logfile.read_text())


def mixed(writer, early, late, waves):
    histories = []
    planned = []
    started = time.monotonic_ns()
    deadline = started / 1e9 + 90

    def call(worker, op, **values):
        worker.send(op, **values)
        return worker.receive(deadline)

    def reads(worker, vectors):
        return [call(worker, 'knn', vector=query, k=10) for query in vectors]

    for index, wave in enumerate(waves, 1):
        _, _, early_pin = call(early, 'pin')
        publication = call(writer, 'status')[2]['publications'] if index % 4 == 0 else None
        writer.send('write_wave', batches=wave['writes'])
        first = reads(early, wave['early'][:3])
        writes = writer.receive(deadline)
        if publication is not None:
            status = call(writer, 'status')[2]
            if status['publications'] <= publication:
                job = call(writer, 'compact')[2]['job']
                while True:
                    status = call(writer, 'status', job=job)[2]
                    if status['job']['state'] not in {'running', 'queued'}:
                        break
                    time.sleep(0.002)
            assert status['publications'] > publication, status
            planned.append(dict(wave=index, publications_before=publication,
                                publications_after=status['publications'], generation=status['generation']))
        first += reads(early, wave['early'][3:])
        call(early, 'release')
        _, _, late_pin = call(late, 'pin')
        second = reads(late, wave['late'])
        call(late, 'release')
        histories.append((early_pin, late_pin, writes, first, second))
    elapsed = (second[-1][1] - started) / 1e9
    assert elapsed <= 90, elapsed
    return elapsed, histories, planned


def verify_histories(oracle, histories, waves):
    batch_count = overlap_count = 0
    samples = []
    for index, ((early_pin, late_pin, writes, early, late), wave) in enumerate(zip(histories, waves), 1):
        assert len(writes) == 4 and len(early) == len(late) == 4
        overlap = any(qa < wb and wa < qb for qa, qb, _ in early[:3] for wa, wb, _ in writes)
        assert overlap, f'wave {index} had no overlapping query and write response interval'
        overlap_count += overlap
        assert early[0][2] == early[-1][2], f'wave {index} early view drifted'
        for half, pin, results, vectors in (('early', early_pin, early, wave['early']),
                                            ('late', late_pin, late, wave['late'])):
            if half == 'late':
                for items, (_, _, reply) in zip(wave['writes'], writes):
                    oracle.apply(items, reply)
                    batch_count += 1
            for (start, end, reply), query in zip(results, vectors):
                assert reply['generation'] == pin['generation'] and reply['upper'] == pin['upper']
                oracle.check(reply, query, 10)
                samples.append(dict(wave=index, reader=half, latency_ms=(end-start)/1e6,
                                    visited_blocks=reply['visited_blocks'], skipped_blocks=reply['skipped_blocks'],
                                    distance_calculations=reply['distance_calculations']))
    for probe in (histories[0][3][0][2], histories[0][4][0][2]):
        assert [(n['id'], n['distance']) for n in probe['neighbors'][:2]] == [(0, 1000000), (255, 1000000)]
    assert batch_count == 96 and len(samples) == 192 and overlap_count == 24
    return samples, batch_count, overlap_count


def run_round(directory, inputs):
    directory.mkdir()
    service = Service(directory / 'data')
    workers = []
    try:
        service.ready()
        oracle = Oracle()
        with Peer(service.port) as initial:
            for items in inputs['initial']:
                oracle.apply(items, initial.ok('apply', items=items))
        context = multiprocessing.get_context('fork')
        for name in ('writer', 'early', 'late'):
            worker = Worker(context, service.port, directory / f'{name}.log')
            workers.append(worker)
            worker.receive(time.monotonic() + 12)
        elapsed, histories, planned = mixed(*workers, inputs['waves'])
        workers[0].send('status')
        status = workers[0].receive(time.monotonic() + 12)[2]
        samples, batches, overlapping = verify_histories(oracle, histories, inputs['waves'])
        assert service.stop() == 0
        scale = {'linux': 1, 'darwin': 1024}.get(service.info['platform'])
        assert scale and service.rss > 0, (service.info, service.rss)
        latencies = sorted(sample['latency_ms'] for sample in samples)
        return dict(seconds=elapsed, batches=batches, throughput=batches / elapsed,
                    latency=latencies[math.ceil(0.95 * len(latencies)) - 1],
                    peak_rss=service.rss / scale, ru_maxrss_native=service.rss, service_pid=service.pid,
                    service_platform=service.info['platform'], overlap_waves=overlapping,
                    queries=len(samples), query_samples=samples,
                    counters={key: sum(sample[key] for sample in samples)
                              for key in ('visited_blocks', 'skipped_blocks', 'distance_calculations')},
                    compaction_publications=status['publications'], planned_compactions=planned,
                    final_levels=status['levels'], reclaimed_bytes=status['reclaimed_bytes'])
    finally:
        clients = [worker.stop() for worker in workers]
        try:
            service.stop()
        finally:
            print(json.dumps(dict(service=service.logs(), clients=clients)), flush=True)
