#!/usr/bin/env python3
"""Verified concurrent-client workload on temporary local Fast-KV clusters."""
import argparse
import asyncio
import contextlib
import math
import os
from pathlib import Path
import platform
import resource
import socket
import statistics
import subprocess
import sys
import tempfile
import time

from test_cluster_replication import ask, await_true, stop

HOST = '127.0.0.1'
PORT = 7001
INITIAL = b'x' * 64


async def exchange(reader, writer, command, expected=None):
    writer.write(command + b'\n')
    await writer.drain()
    reply = await asyncio.wait_for(reader.readline(), timeout=30)
    if not reply.endswith(b'\n') or (expected is not None and reply != expected + b'\n') or reply.startswith(b'ERR '):
        raise RuntimeError(f'{command[:80]!r}: expected {expected!r}, got {reply[:100]!r}')
    return reply[:-1]


async def connect(port=PORT):
    reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, port), timeout=10)
    return reader, writer


async def close_all(connections):
    for _, writer in connections:
        writer.close()
    await asyncio.gather(*(writer.wait_closed() for _, writer in connections), return_exceptions=True)


@contextlib.contextmanager
def cluster(manager, storage, capacity, shards, replicas, limit, soft_limit=None):
    env = os.environ.copy()
    env['FASTKV_ROUTER_MAX_CLIENTS'] = str(limit)
    for name in ('FASTKV_NOFILE_LIMIT', 'FASTKV_CGROUP_PARENT', 'FASTKV_NODE_MEMORY_MAX_BYTES'):
        env.pop(name, None)
    with tempfile.TemporaryDirectory(prefix='fastkv-scale-') as directory:
        logfile = Path(directory) / 'manager.log'
        with logfile.open('w+') as log:
            def set_soft():
                _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
                resource.setrlimit(resource.RLIMIT_NOFILE, (soft_limit, hard))
            proc = subprocess.Popen([manager, storage, '99', str(capacity), str(shards), str(replicas)],
                                    cwd=directory, env=env, stdout=log, stderr=subprocess.STDOUT,
                                    start_new_session=True, preexec_fn=set_soft if soft_limit else None)
            try:
                await_true(lambda: ask(PORT, 'PING') == 'PONG', seconds=20)
                yield proc
            except BaseException:
                log.flush()
                print(logfile.read_text(errors='replace')[-4000:], file=sys.stderr)
                raise
            finally:
                stop(proc)


def key(i):
    return f'scale:{i:04d}'.encode()


async def seed(clients, shards):
    conn = await connect()
    owners = []
    try:
        r,w = conn
        for i in range(clients):
            await exchange(r,w,b'SET ' + key(i) + b' ' + INITIAL,b'OK')
        for i in range(clients):
            owners.append(int(await exchange(r,w,b'WHERE ' + key(i))))
        if len(set(owners)) != shards:
            raise RuntimeError(f'expected {shards} shards, got {set(owners)}')
        return owners
    finally:
        await close_all([conn])


async def sample_resources(pid, samples, done):
    while not done.is_set():
        try:
            ps = await asyncio.create_subprocess_exec('ps','-o','rss=','-o','pcpu=','-p',str(pid), stdout=asyncio.subprocess.PIPE,
                                                       stderr=asyncio.subprocess.DEVNULL, env={**os.environ, 'LC_ALL':'C'})
            out,_ = await ps.communicate()
            rss_text, cpu_text = out.split()
            rss = int(rss_text)
            cpu = float(cpu_text)
            fdpath = Path(f'/proc/{pid}/fd')
            fds = len(list(fdpath.iterdir())) if fdpath.is_dir() else None
            samples.append((rss,fds,cpu))
        except (OSError, ValueError):
            pass
        try:
            await asyncio.wait_for(done.wait(), timeout=.5)
        except asyncio.TimeoutError:
            pass


async def measure(proc, clients, operations, owners, replicas):
    connections = []
    samples = []
    done = asyncio.Event()
    fdpath = Path(f'/proc/{proc.pid}/fd')
    idle_fds = len(list(fdpath.iterdir())) if fdpath.is_dir() else None
    # Establish the complete population before the timed workload; batches keep
    # the initial connect burst within the platform's listen backlog.
    try:
        for offset in range(0,clients,32):
            results = await asyncio.gather(*(connect() for _ in range(min(32,clients-offset))), return_exceptions=True)
            connections.extend(c for c in results if not isinstance(c, BaseException))
            for c in results:
                if isinstance(c, BaseException): raise c
        await asyncio.gather(*(exchange(r,w,b'PING',b'PONG') for r,w in connections))
        print(f'All {clients} client connections verified and held open',flush=True)
        monitor = asyncio.create_task(sample_resources(proc.pid,samples,done))
        async def worker(i,r,w):
            value = INITIAL
            latencies = []
            for j in range(i,operations,clients):
                step = j // clients
                write = step % 5 == 0
                if write:
                    value = f'{i:04d}{step:060d}'.encode()
                    command, expected = b'SET ' + key(i) + b' ' + value, b'OK'
                else:
                    command, expected = b'GET ' + key(i), value
                before = time.perf_counter_ns()
                await exchange(r,w,command,expected)
                latencies.append((time.perf_counter_ns()-before)/1e6)
            return latencies,value
        start = time.perf_counter()
        try:
            results = await asyncio.gather(*(worker(i,r,w) for i,(r,w) in enumerate(connections)))
            elapsed = time.perf_counter()-start
        finally:
            done.set()
            await monitor
        # The clients remain open through workload completion. Verify final
        # state directly on each primary and replica, with persistent probes.
        probes = {}
        try:
            for port in sorted(set(owners)):
                probes[port] = await connect(port)
                if replicas: probes[port+1000] = await connect(port+1000)
            for i,(_,value) in enumerate(results):
                await exchange(*connections[i],b'GET ' + key(i),value)
                await exchange(*probes[owners[i]],b'GET ' + key(i),value)
                if replicas: await exchange(*probes[owners[i]+1000],b'GET ' + key(i),value)
        finally:
            await close_all(list(probes.values()))
        latencies = sorted(x for times,_ in results for x in times)
        assert len(latencies) == operations
        p99 = latencies[math.ceil(.99*len(latencies))-1]
        rss = max((x for x,_,_ in samples),default=0)
        fds = max((y for _,y,_ in samples if y is not None),default=0)
        cpu = max((z for _,_,z in samples),default=0)
        print(f'PASS: {operations:,} verified operations; final primary/replica values verified',flush=True)
        print(f'throughput={operations/elapsed:.1f} ops/s elapsed={elapsed:.2f}s avg_ms={statistics.mean(latencies):.3f} '
              f'p99_ms={p99:.3f} sampled_router_peak_rss_kib={rss or "unavailable"} '
              f'sampled_router_peak_fds={fds or "unavailable"} '
              f'sampled_router_ps_cpu_pct={cpu if samples else "unavailable"}',flush=True)
    finally:
        await close_all(connections)
    if idle_fds is not None:
        # Warm storage lanes and per-shard journals may remain open, but the
        # client descriptor population must disappear after the clients close.
        for _ in range(100):
            remaining = len(list(fdpath.iterdir()))
            if remaining <= idle_fds + 32:
                break
            await asyncio.sleep(.05)
        else:
            raise AssertionError(f'router descriptors did not return near baseline: {idle_fds} -> {remaining}')
        print(f'PASS: router descriptors returned near baseline ({idle_fds} -> {remaining})',flush=True)
    # Ensure released connection slots are usable again.
    conn = await connect()
    try: await exchange(*conn,b'PING',b'PONG')
    finally: await close_all([conn])


def admission_test(manager, storage):
    # Limit selected from RLIMIT_NOFILE: 144 - 128 reserved = 16 clients.
    async def exercise():
        conns = []
        try:
            for _ in range(16):
                conn = await connect(); conns.append(conn)
                await exchange(*conn,b'PING',b'PONG')
            extra = await connect()
            try:
                try: await exchange(*extra,b'PING',b'PONG')
                except (ConnectionError, RuntimeError): pass
                else: raise AssertionError('router accepted client above effective limit')
            finally: await close_all([extra])
            await exchange(*conns[0],b'PING',b'PONG')
            await close_all([conns.pop()])
            # Poll may not have observed the peer close yet.
            for _ in range(50):
                conn = await connect()
                try:
                    await exchange(*conn,b'PING',b'PONG')
                    break
                except (ConnectionError,RuntimeError): await asyncio.sleep(.02)
                finally: await close_all([conn])
            else: raise AssertionError('freed slot not reusable')
        finally: await close_all(conns)
    with cluster(manager,storage,1048576,1,0,1024,soft_limit=144):
        asyncio.run(exercise())
    print('PASS: descriptor-aware admission, overload rejection and slot reuse',flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('manager'); p.add_argument('storage')
    p.add_argument('--clients',type=int,default=1000)
    p.add_argument('--operations',type=int,default=10000)
    p.add_argument('--shards',type=int,choices=[1,2,4,8],default=2)
    p.add_argument('--replicas',type=int,choices=[0,1],default=1)
    p.add_argument('--skip-admission',action='store_true')
    args = p.parse_args()
    if not 16 <= args.clients <= 1000 or args.operations < args.clients or args.clients < args.shards*16:
        p.error('require 16–1000 clients, at least 16 per shard, operations >= clients')
    soft,_ = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < args.clients+128+16:
        p.error('raise the shell file-descriptor limit (e.g. ulimit -n 4096) before running')
    manager,storage = (str(Path(x).resolve()) for x in (args.manager,args.storage))
    for port in [PORT]+list(range(6381,6381+args.shards))+list(range(7381,7381+args.shards)):
        with socket.socket() as s:
            if s.connect_ex((HOST,port)) == 0: p.error(f'port {port} busy; stop your existing cluster first')
    if not args.skip_admission: admission_test(manager,storage)
    # Tight capacity forces scale-out without direct writes to storage nodes.
    count = math.ceil(args.clients/args.shards)
    capacity = (count+max(1,math.ceil(count*.03)))*(len(key(0))+len(INITIAL))
    print(f'{platform.platform()} | {args.clients} clients | {args.shards} shards | replicas={args.replicas} | {args.operations} operations',flush=True)
    with cluster(manager,storage,capacity,args.shards,args.replicas,1024) as proc:
        async def run():
            owners = await seed(args.clients,args.shards)
            print('keys per shard: '+str({port:owners.count(port) for port in sorted(set(owners))}),flush=True)
            await measure(proc,args.clients,args.operations,owners,args.replicas)
        asyncio.run(run())


if __name__ == '__main__': main()
