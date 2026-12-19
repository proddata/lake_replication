#!/usr/bin/env python3
"""Drop a real successful PostgreSQL COMMIT reply before it reaches the worker."""
import os
import select
import subprocess
import sys

from wal_direct_coalescing import CoalescingProbe


# Runs only inside the disposable fixture, on loopback. Match COMMIT sent
# alone or after the streamed progress update.
PROXY = r'''
import socket
import threading


def read_exact(connection, size):
    data = bytearray()
    while len(data) < size:
        part = connection.recv(size - len(data))
        if not part:
            raise EOFError
        data.extend(part)
    return bytes(data)


def relay(client):
    server = socket.create_connection(('127.0.0.1', 5432))
    commit = threading.Event()
    def receive_queries():
        try:
            length = read_exact(client, 4)
            server.sendall(length + read_exact(client, int.from_bytes(length, 'big') - 4))
            while True:
                header = read_exact(client, 5)
                body = read_exact(client, int.from_bytes(header[1:], 'big') - 4)
                if header[:1] == b'Q' and (body == b'COMMIT\0' or body.endswith(b'; COMMIT\0')):
                    commit.set()
                server.sendall(header + body)
        except (OSError, EOFError):
            try:
                server.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    with client, server:
        threading.Thread(target=receive_queries, daemon=True).start()
        try:
            while True:
                header = read_exact(server, 5)
                body = read_exact(server, int.from_bytes(header[1:], 'big') - 4)
                if commit.is_set() and header[:1] == b'C' and body == b'COMMIT\0':
                    print('dropped successful COMMIT completion', flush=True)
                    client.shutdown(socket.SHUT_RDWR)
                    return
                client.sendall(header + body)
        except (OSError, EOFError):
            pass


with socket.create_server(('127.0.0.1', 15432)) as listener:
    print('ready', flush=True)
    while True:
        client, _ = listener.accept()
        threading.Thread(target=relay, args=(client,), daemon=True).start()
'''


class LostReply(CoalescingProbe):
    def expect_proxy(self, proxy, message):
        ready, _, _ = select.select([proxy.stdout], [], [], 10)
        self.check(message, proxy.stdout.readline().strip() if ready else '<timeout>', message)

    def exercise(self):
        streaming = os.environ.get('WAL_DIRECT_LOST_REPLY_STREAMING') == '1'
        settings = {'LAKE_DIRECT_STREAMING': '1', 'LAKE_DIRECT_DEBUG_STREAMING': '1'} if streaming else {}
        self.bootstrap()
        before = self.state()
        self.sql("BEGIN; INSERT INTO a VALUES(1,'durable',NULL); "
                 "INSERT INTO b VALUES(1,'durable'); COMMIT;")
        # Keep stdin open as a lifetime lease. Closing it ends the proxy even
        # when Compose does not forward signals to the process in the container.
        proxy_code = ('import os, sys, threading\n'
                      'def stop_on_eof():\n sys.stdin.read(); os._exit(0)\n'
                      'threading.Thread(target=stop_on_eof, daemon=True).start()\n' + PROXY)
        with subprocess.Popen(self.compose + ['exec','-T','postgres','python3','-c',proxy_code],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as proxy:
            try:
                self.expect_proxy(proxy, 'ready')
                result = self.command(self.worker(LAKE_DIRECT_ADDRESS='127.0.0.1:15432',
                                                  LAKE_DIRECT_TRACE_PHASES='1', **settings), required=False)
                self.expect_proxy(proxy, 'dropped successful COMMIT completion')
                self.check('worker reconnects after lost sink reply', result.returncode == 0 and
                           'direct_reconnect attempt=1 cause=publication connection lost' in result.stderr
                           and ' phase=commit ' not in result.stderr, True)
            finally:
                proxy.stdin.close()
                try:
                    proxy.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proxy.kill()
                    proxy.wait()
        self.check('committed batch durable', self.counts(), (1, 1))
        self.equal()
        self.wait(f"""SELECT confirmed_flush_lsn=coalesce(replay_lsn,published_lsn) AND published_lsn>'{before}'::pg_lsn
            FROM pg_replication_slots JOIN lake_direct.stream USING(slot_name)""", 't')
        self.wait("SELECT active FROM pg_replication_slots WHERE slot_name='wal_direct_slot'", 'f')
        self.sql("INSERT INTO a VALUES(2,'after restart',NULL)")
        if streaming:
            self.command(self.worker(**settings))
        else:
            self.run_group(1)
        self.check('restart skips durable batch', self.counts(), (2, 2))
        self.wait('SELECT confirmed_flush_lsn=published_lsn FROM pg_replication_slots '
                  'JOIN lake_direct.stream USING(slot_name)', 't')
        self.sql("SELECT pg_drop_replication_slot('wal_direct_slot')")


if __name__ == '__main__':
    sys.exit(LostReply().run())
