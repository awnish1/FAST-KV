"""Ownership hints: migration, stale hits, expiration, promotion and restart."""
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import tempfile

from test_cluster_replication import ask, await_true, stop


def run(manager, server):
    manager, server = (str(pathlib.Path(p).resolve()) for p in (manager, server))
    for port in (7001, 6381, 6382, 7381, 7382):
        with socket.socket() as sock:
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'Port {port} busy; stop the existing cluster')
    def wire(command):
        return ask(7001, command)
    def start(root, log, replicas):
        return subprocess.Popen([manager, server, '99', '4096', '2', str(replicas)],
                                cwd=root, stdout=log, stderr=subprocess.STDOUT,
                                start_new_session=True)
    with tempfile.TemporaryDirectory(prefix='fastkv-owner-index-') as root:
        with (pathlib.Path(root) / 'manager.log').open('w+') as log:
            proc = start(root, log, 1)
            try:
                await_true(lambda: wire('PING') == 'PONG')
                assert wire('SET moving old') == 'OK'
                assert wire('WHERE moving') == '6381'
                assert wire('GET moving') == 'old'
                assert wire('SET filler ' + 'x'*3800) == 'OK'
                assert wire('SET second ' + 'y'*1000) == 'OK'
                assert wire('WHERE second') == '6382'
                assert wire('MOVE moving 6382') == 'OK'
                assert wire('GET moving') == 'old'
                assert wire('WHERE moving') == '6382'
                assert ask(6381, 'EXISTS moving') == '0'
                assert ask(7382, 'GET moving') == 'old'
                assert wire('SET moving new') == 'OK'
                assert wire('GET moving') == 'new'
                print('PASS: warm hints follow migration and updates', flush=True)
                assert wire('DEL moving') == '1'
                assert wire('GET moving') == '(nil)'
                assert wire('WHERE moving') == '(nil)'
                assert wire('SET moving again') == 'OK'
                assert wire('GET moving') == 'again'
                assert wire('SET literal (nil)') == 'OK'
                assert wire('GET literal') == '(nil)'
                assert wire('EXISTS literal') == '1'
                assert wire('WHERE literal') != '(nil)'
                assert wire('SET literal new') == 'OK'
                assert wire('GET literal') == 'new'
                assert wire('SET literal (nil)') == 'OK'
                assert wire('EXISTS literal') == '1'
                assert wire('SET ttl value EX 1') == 'OK'
                assert wire('GET ttl') == 'value'
                await_true(lambda: wire('GET ttl') == '(nil)')
                assert wire('WHERE ttl') == '(nil)'
                assert wire('SET ttl fresh') == 'OK'
                assert wire('GET ttl') == 'fresh'
                print('PASS: deletion, reinsertion, literal nil and expiration', flush=True)
                port = int(wire('WHERE moving'))
                status = wire('CLUSTER STATUS')
                primary = int(re.search(rf' port={port} \S+ pid=(\d+)', status).group(1))
                os.kill(primary, signal.SIGKILL)
                await_true(lambda: wire('WHERE moving') == str(port + 1000))
                assert wire('GET moving') == 'again'
                assert wire('SET moving promoted') == 'OK'
                assert wire('GET moving') == 'promoted'
                print('PASS: cached logical slot follows promotion', flush=True)
            finally:
                stop(proc)
            proc = start(root, log, 1)
            try:
                await_true(lambda: wire('PING') == 'PONG')
                assert wire('GET moving') == 'promoted'
                assert wire('GET moving') == 'promoted'
                assert wire('WHERE moving') == str(port + 1000)
                assert wire('EXISTS literal') == '1'
                print('PASS: cold index recovers owners after restart', flush=True)
            finally:
                stop(proc)
    # Direct writes inject a stale hint caused by LRU eviction. This is not
    # supported application traffic; replication is disabled in this scenario.
    with tempfile.TemporaryDirectory(prefix='fastkv-owner-eviction-') as root:
        with (pathlib.Path(root) / 'manager.log').open('w+') as log:
            proc = start(root, log, 0)
            try:
                await_true(lambda: wire('PING') == 'PONG')
                assert wire('SET victim old') == 'OK'
                assert wire('GET victim') == 'old'
                assert ask(6381, 'SET filler ' + 'z'*4090) == 'OK'
                assert ask(6381, 'EXISTS victim') == '0'
                # Update directly, before a GET/WHERE can invalidate the stale hint.
                assert wire('SET victim new') == 'OK'
                assert wire('WHERE victim') == '6382'
                assert wire('GET victim') == 'new'
                print('PASS: stale hint after eviction falls back to live shards', flush=True)
            finally:
                stop(proc)
    print('ALL OWNERSHIP INDEX TESTS PASSED', flush=True)


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: test_owner_index.py PATH_MANAGER PATH_FAST_KV')
    run(*sys.argv[1:])
