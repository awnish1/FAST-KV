"""Bounded read batches: response isolation, ordering, TTL and replica promotion."""
import contextlib
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time

from test_cluster_replication import ask, await_true, stop


def burst(cases, rounds=1):
    with contextlib.ExitStack() as stack:
        streams = []
        for _ in cases:
            sock = stack.enter_context(socket.create_connection(('127.0.0.1', 7001), timeout=10))
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            streams.append(stack.enter_context(sock.makefile('rwb')))
        for _ in range(rounds):
            for stream, (command, _) in zip(streams, cases):
                stream.write((command + '\n').encode())
                stream.flush()
            for stream, (_, expected) in zip(streams, cases):
                reply = stream.readline()
                assert reply == (expected + '\n').encode(), (len(reply), reply[:100], expected[:100])


def run(manager, server):
    manager, server = (str(pathlib.Path(p).resolve()) for p in (manager, server))
    for port in (7001, 6381, 6382, 7381, 7382):
        with socket.socket() as sock:
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'Port {port} busy; stop the existing cluster')
    def wire(command):
        return ask(7001, command)
    with tempfile.TemporaryDirectory(prefix='fastkv-parallel-reads-') as root:
        with (pathlib.Path(root) / 'manager.log').open('w+') as log:
            proc = subprocess.Popen([manager, server, '99', '65536', '2', '1'], cwd=root,
                                    stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            try:
                await_true(lambda: wire('PING') == 'PONG')
                assert wire('SET first alpha') == 'OK'
                assert wire('SET filler ' + 'x'*54000) == 'OK'
                large = 'y'*20000
                assert wire('SET second ' + large) == 'OK'
                assert wire('WHERE first') == '6381'
                assert wire('WHERE second') == '6382'
                assert wire('SET literal (nil)') == 'OK'
                cases = [('GET first', 'alpha'), ('GET second', large)] * 16
                burst(cases, 40)
                print('PASS: 1280 concurrent reads across two shards, including large replies', flush=True)
                burst([('GET first', 'alpha'), ('GET missing', '(nil)'), ('GET literal', '(nil)')] * 8, 5)
                assert wire('EXISTS literal') == '1'
                assert wire('SET expiring live EX 1') == 'OK'
                time.sleep(1.2)
                burst([('GET first', 'alpha'), ('GET expiring', '(nil)')] * 8)
                print('PASS: cold/missing, literal nil and expired keys retain normal routing', flush=True)
                with socket.create_connection(('127.0.0.1', 7001), timeout=10) as sock:
                    with sock.makefile('rwb') as stream:
                        stream.write(b'SET first changed\nGET first\nINCR count\nGET count\n')
                        stream.flush()
                        assert [stream.readline() for _ in range(4)] == [b'OK\n', b'changed\n', b'1\n', b'1\n']
                burst([('GET first', 'changed'), ('GET second', large)] * 16)
                print('PASS: per-client pipeline order and read-after-write', flush=True)
                pid = int(re.search(r' port=6381 \S+ pid=(\d+)', wire('CLUSTER STATUS')).group(1))
                os.kill(pid, signal.SIGKILL)
                await_true(lambda: wire('WHERE first') == '7381')
                burst([('GET first', 'changed'), ('GET second', large)] * 16, 10)
                assert wire('SET first promoted') == 'OK'
                burst([('GET first', 'promoted')] * 16)
                print('PASS: read lanes recover after primary promotion', flush=True)
            except Exception:
                log.flush()
                print((pathlib.Path(root) / 'manager.log').read_text()[-4000:], file=sys.stderr)
                raise
            finally:
                stop(proc)
    print('ALL PARALLEL READ TESTS PASSED', flush=True)


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: test_parallel_reads.py PATH_MANAGER PATH_FAST_KV')
    run(*sys.argv[1:])
