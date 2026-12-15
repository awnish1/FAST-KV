"""Sustained router traffic on persistent clients, with primary/replica verification."""
import concurrent.futures
import pathlib
import socket
import subprocess
import sys
import tempfile

from test_cluster_replication import ask, await_true, stop


def workload(worker):
    key = f'reuse:{worker}'
    with socket.create_connection(('127.0.0.1', 7001), timeout=15) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with sock.makefile('rwb') as stream:
            for iteration in range(500):
                value = f'value:{iteration}'
                for command, expected in ((f'SET {key} {value}', 'OK'),
                                          (f'GET {key}', value)):
                    stream.write((command + '\n').encode())
                    stream.flush()
                    reply = stream.readline()
                    if reply != (expected + '\n').encode():
                        raise AssertionError(f'{command}: {reply!r}')


def run(manager, server):
    manager, server = (str(pathlib.Path(p).resolve()) for p in (manager, server))
    for port in (7001, 6381, 7381):
        with socket.socket() as sock:
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'Port {port} busy; stop the existing cluster')
    for replicas in (0, 1):
        with tempfile.TemporaryDirectory(prefix='fastkv-connection-reuse-') as directory:
            logfile = pathlib.Path(directory) / 'manager.log'
            with logfile.open('w+') as log:
                proc = subprocess.Popen([manager, server, '95', '1048576', '1', str(replicas)],
                                        cwd=directory, stdout=log, stderr=subprocess.STDOUT,
                                        start_new_session=True)
                try:
                    await_true(lambda: ask(7001, 'PING') == 'PONG')
                    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                        list(pool.map(workload, range(8)))
                    for worker in range(8):
                        assert ask(6381, f'GET reuse:{worker}') == 'value:499'
                        if replicas:
                            assert ask(7381, f'GET reuse:{worker}') == 'value:499'
                    print(f'PASS: 8000 verified operations, 8 clients, replicas={replicas}', flush=True)
                except Exception:
                    log.flush()
                    print(logfile.read_text()[-4000:], file=sys.stderr)
                    raise
                finally:
                    stop(proc)


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: test_node_connection_reuse.py PATH_MANAGER PATH_FAST_KV')
    run(*sys.argv[1:])
