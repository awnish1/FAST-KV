"""Same-shard pipelines: ordering, partial failures and restart replay."""
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from test_cluster_replication import ask, await_true, stop
import contextlib
import os
import signal
import socket
import time


def pair(proc, commands):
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
            _, status = os.waitpid(proc.pid, os.WUNTRACED)
            assert os.WIFSTOPPED(status)
            for stream, command in zip(streams, commands):
                stream.write((command + '\n').encode()); stream.flush()
        finally:
            os.kill(proc.pid, signal.SIGCONT)
        return [stream.readline().decode().rstrip('\n') for stream in streams]


def run(manager, server, simulated):
    manager, server = map(lambda p: str(Path(p).resolve()), (manager, server))
    with tempfile.TemporaryDirectory(prefix='fastkv-same-shard-') as directory:
        root = Path(directory)
        if simulated:
            fixture = root / 'storage-fixture'
            shutil.copyfile(Path(__file__).with_name('test_replication_preflight.py'), fixture)
            fixture.chmod(0o700)
            server = str(fixture)
        journal = root / 'cluster-data/lifetime-shard-1.intent'
        wire = lambda cmd: ask(7001, cmd)
        with (root / 'manager.log').open('w+') as log:
            def start():
                return subprocess.Popen([manager, server, '99', '65536', '1', '1'], cwd=root,
                                        stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            proc = start()
            try:
                await_true(lambda: wire('PING') == 'PONG')
                for key in ('first', 'second'):
                    assert wire(f'SET {key} aaaaa') == 'OK'
                    assert wire(f'WHERE {key}') == '6381'
                assert pair(proc, ['SET first bbbbb', 'SET second ccccc']) == ['OK', 'OK']
                assert journal.is_file() and journal.stat().st_size == 0, 'no same-shard batch'
                for port in (6381, 7381):
                    assert ask(port, 'GET first') == 'bbbbb' and ask(port, 'GET second') == 'ccccc'
                print('PASS: same-shard batch commits both values and clears shared journal', flush=True)
                if simulated:
                    (root / 'reject-primary').touch()
                    commands = ['SET first ddddd', 'SET second eeeee']
                    outcomes = pair(proc, commands)
                    assert sorted(outcomes) == ['ERR primary rejected', 'OK'], outcomes
                    for key, previous, new, result in zip(('first', 'second'), ('bbbbb', 'ccccc'), ('ddddd', 'eeeee'), outcomes):
                        expected = new if result == 'OK' else previous
                        await_true(lambda: ask(7381, f'GET {key}') == expected)
                        assert wire(f'GET {key}') == expected
                    print('PASS: only accepted primary mutations are replicated', flush=True)
                    (root / 'reject-replica').touch()
                    outcomes = pair(proc, ['SET first rrrrr', 'SET second sssss'])
                    assert all(result.startswith('ERR replication failed') for result in outcomes), outcomes
                    for key, value in [('first', 'rrrrr'), ('second', 'sssss')]:
                        await_true(lambda: ask(7381, f'GET {key}') == value, 15)
                        assert wire(f'GET {key}') == value
                    print('PASS: partial replica rejection withholds success and resynchronizes the shard', flush=True)
                    (root / 'crash-primary').touch()
                    outcomes = pair(proc, ['SET first fffff', 'SET second ggggg'])
                    assert all(result.startswith('ERR') for result in outcomes), outcomes
                    for key, value in [('first', 'fffff'), ('second', 'ggggg')]:
                        await_true(lambda: wire(f'GET {key}') == value, 15)
                        await_true(lambda: ask(7381, f'GET {key}') == value, 15)
                    assert wire('WHERE first') == '6381'
                    assert journal.stat().st_size == 0
                    print('PASS: lost pipeline reply withholds success and replays entire intent', flush=True)
                else:
                    assert pair(proc, ['SET first ddddd', 'SET first eeeee']) == ['OK', 'OK']
                    assert wire('GET first') in ('ddddd', 'eeeee')
                    assert wire('GET first') == ask(7381, 'GET first')
                    assert pair(proc, ['SET first longer-than-before', 'SET second zzzzz']) == ['OK', 'OK']
                    assert wire('GET first') == 'longer-than-before'
                    assert wire('SET first short EX 30') == 'OK'
                    assert pair(proc, ['SET first reset', 'SET second qqqqq']) == ['OK', 'OK']
                    assert wire('TTL first') == '-1'
                    print('PASS: repeated keys, growing values and TTL use safe fallback', flush=True)
            except Exception:
                log.flush(); print((root/'manager.log').read_text()[-4000:], file=sys.stderr); raise
            finally:
                stop(proc)
            if not simulated:
                journal.write_text('BATCH 2 "first" "recovered1" "second" "recovered2"\n')
                proc = start()
                try:
                    await_true(lambda: wire('PING') == 'PONG')
                    for port in (7001, 6381, 7381):
                        assert ask(port, 'GET first') == 'recovered1'
                        assert ask(port, 'GET second') == 'recovered2'
                    assert journal.stat().st_size == 0
                finally:
                    stop(proc)
                journal.write_text('BATCH 2 "first" "not-applied"')
                proc = start()
                try:
                    await_true(lambda: wire('PING') == 'PONG')
                    assert wire('GET first') == 'recovered1'
                    assert journal.stat().st_size == 0
                finally:
                    stop(proc)
                print('PASS: complete batch replays; incomplete batch never applies', flush=True)


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: test_same_shard_batch.py MANAGER FAST_KV')
    run(*sys.argv[1:], simulated=True)
    run(*sys.argv[1:], simulated=False)
    print('ALL SAME-SHARD BATCH TESTS PASSED', flush=True)
