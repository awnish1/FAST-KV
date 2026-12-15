"""Independent-shard SET batching: overlap, fault isolation, restart and backup."""
import contextlib
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import zipfile

from test_cluster_replication import ask, await_true, stop

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard.backup_ops import create_backup, BackupError


def pair(proc, commands):
    # Both streams are accepted before we submit the requests together.
    # Pause only the manager, not the storage workers, to ensure a single poll sees both.
    with contextlib.ExitStack() as stack:
        streams = []
        for _ in commands:
            sock = stack.enter_context(socket.create_connection(('127.0.0.1', 7001), timeout=10))
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            stream = stack.enter_context(sock.makefile('rwb'))
            stream.write(b'PING\n'); stream.flush()
            assert stream.readline() == b'PONG\n'
            streams.append(stream)
        time.sleep(.05)
        os.kill(proc.pid, signal.SIGSTOP)
        try:
            for stream, command in zip(streams, commands):
                stream.write((command + '\n').encode()); stream.flush()
        finally:
            os.kill(proc.pid, signal.SIGCONT)
        return [stream.readline().decode().rstrip('\n') for stream in streams]


def run(manager, server, simulated):
    manager, server = map(lambda p: str(Path(p).resolve()), (manager, server))
    with tempfile.TemporaryDirectory(prefix='fastkv-parallel-writes-') as directory:
        root = Path(directory)
        if simulated:
            fixture = root / 'storage-fixture'
            shutil.copyfile(Path(__file__).with_name('test_replication_preflight.py'), fixture)
            fixture.chmod(0o700)
            server = str(fixture)
        wire = lambda cmd: ask(7001, cmd)
        journals = [root / f'cluster-data/lifetime-shard-{i}.intent' for i in (1, 2)]
        with (root / 'manager.log').open('w+') as log:
            def start():
                proc = subprocess.Popen([manager, server, '99', '65536', '2', '1'], cwd=root,
                                        stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                return proc
            proc = start()
            try:
                await_true(lambda: wire('PING') == 'PONG')
                assert wire('SET first aaaaa') == 'OK'
                assert wire('SET filler ' + 'x'*54000) == 'OK'
                assert wire('SET second ' + 'y'*20000) == 'OK'
                assert wire('SET second bbbbb') == 'OK'
                assert wire('WHERE first') == '6381' and wire('WHERE second') == '6382'
                if simulated:
                    for port in (6381, 6382, 7381, 7382):
                        (root / f'overlap-{port}').touch()
                    for port in (6381, 6382):
                        (root / f'trace-{port}').touch()
                assert pair(proc, ['SET first ccccc', 'SET second ddddd']) == ['OK', 'OK']
                assert all(j.is_file() and j.stat().st_size == 0 for j in journals)
                if simulated:
                    for port in (6381, 6382):
                        (root / f'trace-{port}').unlink()
                        commands = (root / f'rpc-{port}.log').read_text().splitlines()
                        assert commands == ['GET', 'SET'], commands
                    print('PASS: parallel non-growing writes omit primary capacity and EXISTS probes', flush=True)
                assert ask(7381, 'GET first') == 'ccccc' and ask(7382, 'GET second') == 'ddddd'
                if simulated:
                    assert all((root / f'entered-{port}').exists() for port in (6381, 6382, 7381, 7382))
                    print('PASS: primary mutations and replica mutations actually overlap on distinct shards', flush=True)
                    (root / 'crash-primary').touch()
                    outcomes = pair(proc, ['SET first eeeee', 'SET second fffff'])
                    assert outcomes[0].startswith('ERR') and outcomes[1] == 'OK', outcomes
                    await_true(lambda: wire('GET first') == 'eeeee', 15)
                    await_true(lambda: ask(7381, 'GET first') == 'eeeee', 15)
                    assert wire('WHERE first') == '6381'  # never promote a stale copy
                    assert wire('GET second') == 'fffff' and ask(7382, 'GET second') == 'fffff'
                    assert all(j.stat().st_size == 0 for j in journals)
                    print('PASS: lost primary reply isolated; independent shard acknowledged and recovered', flush=True)
                else:
                    for i in range(20):
                        a, b = f'{i:05}', f'{i+1:05}'
                        assert pair(proc, [f'SET first {a}', f'SET second {b}']) == ['OK', 'OK']
                        assert wire('GET first') == a and wire('GET second') == b
                        assert ask(7381, 'GET first') == a and ask(7382, 'GET second') == b
                    assert pair(proc, ['SET first 11111', 'SET first 22222']) == ['OK', 'OK']
                    assert wire('GET first') in ('11111', '22222')  # cross-client order is unspecified
                    with socket.create_connection(('127.0.0.1', 7001), timeout=10) as sock:
                        with sock.makefile('rwb') as stream:
                            stream.write(b'SET first 33333\nSET first 44444\nGET first\n'); stream.flush()
                            assert [stream.readline() for _ in range(3)] == [b'OK\n', b'OK\n', b'44444\n']
                    assert pair(proc, ['SET first longer EX 30', 'SET second zzzzz']) == ['OK', 'OK']
                    assert int(wire('TTL first')) >= 0
                    assert wire('PERSIST first') == '1'
                    print('PASS: real storage, same-shard ordering and TTL fallback', flush=True)
            except Exception:
                log.flush(); print((root/'manager.log').read_text()[-5000:], file=sys.stderr); raise
            finally:
                stop(proc)
            if not simulated:
                journals[0].write_text('"first" "recovered-one" never\n')
                journals[1].write_text('"second" "recovered-two" never\n')
                try:
                    create_backup(root)
                    raise AssertionError('backup accepted pending shard journal')
                except BackupError:
                    pass
                proc = start()
                try:
                    await_true(lambda: wire('PING') == 'PONG')
                    assert wire('GET first') == 'recovered-one' and wire('GET second') == 'recovered-two'
                    assert ask(7381, 'GET first') == 'recovered-one' and ask(7382, 'GET second') == 'recovered-two'
                    assert all(j.stat().st_size == 0 for j in journals)
                finally:
                    stop(proc)
                result = create_backup(root)
                with zipfile.ZipFile(root / 'backups' / result['name']) as archive:
                    assert not any('lifetime-shard-' in name for name in archive.namelist())
                print('PASS: both interrupted intents replay; offline backups reject pending and exclude empty journals', flush=True)


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: test_parallel_writes.py MANAGER FAST_KV')
    run(*sys.argv[1:], simulated=True)
    run(*sys.argv[1:], simulated=False)
    print('ALL PARALLEL WRITE TESTS PASSED', flush=True)
