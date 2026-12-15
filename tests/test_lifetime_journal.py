"""Reusable lifetime intent, recovery and offline backup compatibility."""
import pathlib
import socket
import subprocess
import sys
import tempfile
import time
import zipfile

from test_cluster_replication import ask, await_true, stop

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from dashboard.backup_ops import BackupError, create_backup


def run(manager, server):
    manager, server = (str(pathlib.Path(p).resolve()) for p in (manager, server))
    for port in (7001, 6381, 7381):
        with socket.socket() as sock:
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'Port {port} busy; stop the existing cluster')

    def wire(command):
        return ask(7001, command)

    with tempfile.TemporaryDirectory(prefix='fastkv-lifetime-journal-') as directory:
        root = pathlib.Path(directory)
        journal = root / 'cluster-data/lifetime.intent'
        legacy = root / 'cluster-data/pending_lifetime_write'
        expiry = root / 'cluster-data/expirations.meta'
        with (root / 'manager.log').open('w+') as log:
            def start():
                proc = subprocess.Popen([manager, server, '99', '65536', '1', '1'],
                                        cwd=root, stdout=log, stderr=subprocess.STDOUT,
                                        start_new_session=True)
                try:
                    await_true(lambda: wire('PING') == 'PONG')
                except BaseException:
                    stop(proc)
                    raise
                return proc

            proc = start()
            try:
                assert wire('SET permanent old') == 'OK'
                inode = journal.stat().st_ino
                for n in range(50):
                    assert wire(f'SET permanent value{n}') == 'OK'
                    assert journal.stat().st_size == 0
                    assert journal.stat().st_ino == inode
                assert ask(7381, 'GET permanent') == 'value49'
                print('PASS: acknowledged writes reuse and clear the same intent file', flush=True)
                assert wire('SET timed old EX 120') == 'OK'
                before = expiry.read_bytes()
                before_inode = expiry.stat().st_ino
                assert wire('SET timed new KEEPTTL') == 'OK'
                assert expiry.read_bytes() == before
                assert expiry.stat().st_ino == before_inode
                print('PASS: unchanged deadline avoids metadata rewrite', flush=True)
            finally:
                stop(proc)

            # Simulate crash after the complete intent was recorded but before
            # the value/expiration transaction finished. Backup must reject it.
            deadline = int(time.time() * 1000) + 120000
            journal.write_text(f'"pending" "recovered" {deadline}\n')
            try:
                create_backup(root)
            except BackupError:
                pass
            else:
                raise AssertionError('backup accepted nonempty lifetime intent')
            proc = start()
            try:
                assert wire('GET pending') == 'recovered'
                assert ask(7381, 'GET pending') == 'recovered'
                assert f'pending {deadline}\n' in expiry.read_text()
                assert journal.stat().st_size == 0
                print('PASS: complete pending intent replays with original deadline and replica', flush=True)
            finally:
                stop(proc)

            journal.write_text('"incomplete" "not-applied"')
            proc = start()
            try:
                assert wire('EXISTS incomplete') == '0'
                assert journal.stat().st_size == 0
                assert wire('GET permanent') == 'value49'
                print('PASS: incomplete intent discarded without applying a mutation', flush=True)
            finally:
                stop(proc)

            # Complete but already expired intents must not resurrect a key.
            journal.write_text(f'"permanent" "expired" {int(time.time()*1000)-1000}\n')
            proc = start()
            try:
                assert wire('EXISTS permanent') == '0'
                assert ask(7381, 'EXISTS permanent') == '0'
                assert journal.stat().st_size == 0
                print('PASS: expired pending intent does not resurrect a key', flush=True)
            finally:
                stop(proc)

            legacy.write_text('"legacy" "recovered" never\n')
            proc = start()
            try:
                assert wire('GET legacy') == 'recovered'
                assert not legacy.exists()
                assert wire('SET legacy updated') == 'OK'
                assert journal.stat().st_size == 0
                print('PASS: legacy journal recovery remains compatible', flush=True)
            finally:
                stop(proc)
            backup = create_backup(root)
            with zipfile.ZipFile(root / 'backups' / backup['name']) as archive:
                assert 'cluster-data/lifetime.intent' not in archive.namelist()
            print('PASS: clean reusable journal excluded from offline backup', flush=True)
    print('ALL LIFETIME JOURNAL TESTS PASSED')


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: test_lifetime_journal.py MANAGER FAST_KV')
    run(*sys.argv[1:])
