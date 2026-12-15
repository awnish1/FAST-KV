#!/usr/bin/env python3
"""Deterministic replica preflight and acknowledgement fault injection.

A small storage protocol fixture makes faults occur at specific RPC boundaries.
The real storage engine is exercised separately by test_cluster_replication.py.
"""
import os
from pathlib import Path
import shutil
import socketserver
import subprocess
import sys
import tempfile
import threading
import time


def node(port, capacity):
    root = Path.cwd().parents[1]
    aof = Path('data/appendonly.log')
    aof.parent.mkdir(exist_ok=True)
    values = {}
    if aof.exists():
        for line in aof.read_text().splitlines():
            op, key, *args = line.split()
            if op == 'SET':
                values[key] = args[0]
            elif op == 'DEL':
                values.pop(key, None)
    lock = threading.Lock()

    def take(name):
        try:
            (root / name).unlink()
            return True
        except FileNotFoundError:
            return False

    def wait_for(name):
        deadline = time.monotonic() + .4
        while time.monotonic() < deadline:
            if (root / name).exists():
                return True
            time.sleep(.002)
        return False

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            for raw in self.rfile:
                op, *args = raw.decode().split()
                with lock:
                    if (root / f'trace-{port}').exists():
                        with (root / f'rpc-{port}.log').open('a') as trace:
                            trace.write(op + '\n')
                    if op == 'STATS':
                        if port == 7381 and take('fast-preflight-fail'):
                            self.wfile.write(b'ERR replica probe failed\n')
                            continue
                        # Armed by the preceding primary GET, not by the
                        # test process: supervisor heartbeats cannot consume it.
                        if port == 6381 and (root / 'probe-active').exists():
                            (root / 'primary-probe').touch()
                            if not wait_for('standby-probe'):
                                reply = 'ERR sequential preflight'
                            else:
                                reply = None
                            take('probe-active')
                            take('primary-probe')
                            take('standby-probe')
                            if reply:
                                self.wfile.write((reply + '\n').encode())
                                continue
                        elif port == 7381 and (root / 'probe-active').exists():
                            if not wait_for('primary-probe'):
                                self.wfile.write(b'ERR primary probe absent\n')
                                continue
                            fail = take('probe-fail')
                            (root / 'standby-probe').touch()
                            if fail:
                                self.wfile.write(b'ERR replica probe failed\n')
                                continue
                        used = sum(len(k) + len(v) for k, v in values.items())
                        reply = f'used_bytes={used} max_bytes={capacity} keys={len(values)}'
                    elif op == 'GET':
                        if port == 6381 and take('arm-fast-fail'):
                            (root / 'fast-preflight-fail').touch()
                        if port == 6381 and take('arm-probe'):
                            (root / 'probe-active').touch()
                        reply = values.get(args[0], '(nil)')
                    elif op == 'EXISTS':
                        reply = str(int(args[0] in values))
                    elif op == 'PING':
                        reply = 'PONG'
                    elif op == 'SET':
                        if take(f'overlap-{port}'):
                            peer = port + 1 if port in (6381, 7381) else port - 1
                            (root / f'entered-{port}').touch()
                            if not wait_for(f'entered-{peer}'):
                                self.wfile.write(b'ERR mutations did not overlap\n')
                                continue
                        if port == 6381 and take('reject-primary'):
                            reply = 'ERR primary rejected'
                        elif port == 7381 and take('reject-replica'):
                            reply = 'ERR replica rejected'
                        else:
                            if port == 6381 and take('stall-primary'):
                                time.sleep(3)  # mutation could still run after RPC timeout
                            with aof.open('a') as out:
                                out.write(raw.decode())
                            values[args[0]] = args[1]
                            if port == 6381 and take('crash-primary'):
                                os._exit(70)  # applied, but no reply was sent
                            reply = 'OK'
                    else:
                        reply = 'ERR unsupported fixture command'
                    self.wfile.write((reply + '\n').encode())

    class Server(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    with Server(('127.0.0.1', port), Handler) as server:
        server.serve_forever()


def run(manager):
    from test_cluster_replication import ask, await_true, stop
    manager = str(Path(manager).resolve())
    with tempfile.TemporaryDirectory(prefix='fastkv-replication-preflight-') as directory:
        root = Path(directory)
        fixture = root / 'storage-fixture'
        shutil.copyfile(__file__, fixture)
        fixture.chmod(0o700)
        wire = lambda cmd: ask(7001, cmd)
        with (root / 'manager.log').open('w+') as log:
            proc = subprocess.Popen([manager, str(fixture), '99', '65536', '1', '1'],
                                    cwd=root, stdout=log, stderr=subprocess.STDOUT,
                                    start_new_session=True)
            try:
                await_true(lambda: wire('PING') == 'PONG')
                assert wire('SET key old') == 'OK'
                (root / 'arm-probe').touch()
                assert wire('SET key parallel') == 'OK'
                assert ask(7381, 'GET key') == 'parallel'
                print('PASS: owner and standby capacity probes overlap', flush=True)

                (root / 'arm-probe').touch()
                (root / 'probe-fail').touch()
                assert wire('SET key blocked-longer') == 'ERR replica unavailable; write not applied'
                assert ask(6381, 'GET key') == 'parallel'
                assert ask(7381, 'GET key') == 'parallel'
                print('PASS: failed standby preflight prevents primary mutation', flush=True)

                assert wire('WHERE key') == '6381'
                (root / 'trace-6381').touch()
                assert wire('SET key compact') == 'OK'
                (root / 'trace-6381').unlink()
                assert (root / 'rpc-6381.log').read_text().splitlines() == ['GET', 'SET']
                assert ask(7381, 'GET key') == 'compact'
                print('PASS: warm non-growing SET uses one primary GET and one mutation', flush=True)

                (root / 'arm-fast-fail').touch()
                assert wire('SET key short') == 'ERR replica unavailable; write not applied'
                assert ask(6381, 'GET key') == 'compact'
                assert ask(7381, 'GET key') == 'compact'
                print('PASS: non-growing SET still requires healthy standby', flush=True)

                (root / 'reject-primary').touch()
                assert wire('SET key rejected') == 'ERR primary rejected'
                assert ask(7381, 'GET key') == 'compact'
                print('PASS: primary rejection does not mutate replica', flush=True)

                (root / 'reject-replica').touch()
                assert wire('SET key repair') == 'ERR replication failed; primary may have committed write'
                await_true(lambda: ask(7381, 'GET key') == 'repair')
                assert wire('SET key recovered') == 'OK'
                assert ask(7381, 'GET key') == 'recovered'
                print('PASS: replica failure withholds success and rebuilds standby', flush=True)

                (root / 'crash-primary').touch()
                assert wire('SET key uncertain').startswith('ERR ')
                await_true(lambda: wire('GET key') == 'uncertain')
                await_true(lambda: ask(7381, 'GET key') == 'uncertain')
                assert 'promotions=0' in wire('CLUSTER STATUS')
                assert wire('SET key final') == 'OK'
                assert ask(7381, 'GET key') == 'final'
                print('PASS: lost primary reply prevents stale promotion and recovers', flush=True)

                (root / 'stall-primary').touch()
                assert wire('SET key delayed').startswith('ERR ')
                await_true(lambda: wire('GET key') == 'delayed')
                await_true(lambda: ask(7381, 'GET key') == 'delayed')
                assert 'promotions=0' in wire('CLUSTER STATUS')
                print('PASS: timed-out primary is quiesced before replica reseed', flush=True)
            except Exception:
                log.flush()
                print((root / 'manager.log').read_text()[-5000:], file=sys.stderr)
                raise
            finally:
                stop(proc)
    print('ALL REPLICATION PREFLIGHT TESTS PASSED', flush=True)


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1].isdigit():
        node(int(sys.argv[1]), int(sys.argv[2]))
    elif len(sys.argv) == 2:
        run(sys.argv[1])
    else:
        raise SystemExit('Usage: test_replication_preflight.py PATH_MANAGER')
