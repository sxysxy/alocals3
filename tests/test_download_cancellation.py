"""Public cancellation is acknowledged after native file ownership ends."""
import asyncio
import contextlib
from pathlib import Path
import tempfile
import unittest

from alocals3.client import ALocalS3ClientAsync


class ControlledDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_repeated_cancellation_waits_for_native_completion(self):
        ready, cancelled = asyncio.Event(), asyncio.Event()
        completion = asyncio.get_running_loop().create_future()

        class Native:
            def download_cancellation(self):
                class Signal:
                    def cancel(self): cancelled.set()
                return Signal()

            def get_object_to_file(self, *args):
                self.args = args
                ready.set()
                return completion

        native = Native()
        client = ALocalS3ClientAsync.__new__(ALocalS3ClientAsync)
        client._client = native
        task = asyncio.create_task(client.get_object_to_file('bucket', 'key', Path('unused')))
        await ready.wait()
        task.cancel('first cancellation')
        await asyncio.wait_for(cancelled.wait(), 1)
        self.assertFalse(task.done())
        self.assertFalse(completion.cancelled())
        task.cancel('second cancellation')
        await asyncio.sleep(0)
        self.assertFalse(task.done())
        self.assertFalse(completion.cancelled())
        completion.set_exception(RuntimeError('controlled native I/O completion'))
        with self.assertRaises(asyncio.CancelledError) as caught:
            await task
        self.assertEqual(caught.exception.args, ('first cancellation',))
        self.assertTrue(completion.done())

    async def test_get_object_uses_the_acknowledged_download_entry(self):
        calls = []
        client = ALocalS3ClientAsync.__new__(ALocalS3ClientAsync)

        async def download(*args, **kwargs):
            calls.append((args, kwargs))
            return {'content-length': '3'}

        client.get_object_to_file = download
        self.assertIsNone(await client.get_object('bucket', 'key', Path('output')))
        self.assertEqual(calls, [(('bucket', 'key', Path('output')), {})])

    async def test_cancel_after_publication_waits_for_receipt_and_keeps_complete_target(self):
        published, cancelled = asyncio.Event(), asyncio.Event()
        completion = asyncio.get_running_loop().create_future()
        complete_body = b'complete published target\x00' + bytes(range(256)) * 4
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'output'
            output.write_bytes(b'previous complete target')

            class Native:
                def download_cancellation(self):
                    class Signal:
                        def cancel(self): cancelled.set()
                    return Signal()

                def get_object_to_file(self, bucket, key, path, *args):
                    # Deterministically place cancellation after atomic publish
                    # but before the native completion receipt reaches Python.
                    target = Path(path)
                    staged = target.with_name('staged')
                    staged.write_bytes(complete_body)
                    staged.replace(target)
                    published.set()
                    return completion

            client = ALocalS3ClientAsync.__new__(ALocalS3ClientAsync)
            client._client = Native()
            task = asyncio.create_task(client.get_object_to_file('bucket', 'key', output))
            try:
                await asyncio.wait_for(published.wait(), 1)
                self.assertEqual(output.read_bytes(), complete_body)
                self.assertFalse(completion.done())
                task.cancel('cancel after publication')
                await asyncio.wait_for(cancelled.wait(), 1)
                self.assertFalse(task.done())
                self.assertFalse(completion.cancelled())
                task.cancel('repeated cancel while receipt is pending')
                await asyncio.sleep(0)
                self.assertFalse(task.done())
                self.assertFalse(completion.cancelled())

                completion.set_result({'content-length': str(len(complete_body))})
                with self.assertRaises(asyncio.CancelledError) as caught:
                    await task
                self.assertEqual(caught.exception.args, ('cancel after publication',))
                self.assertTrue(client.supports_download_cancellation_drain)
                self.assertEqual(completion.result(), {'content-length': str(len(complete_body))})
                self.assertEqual(output.read_bytes(), complete_body)
                self.assertEqual([path.name for path in Path(directory).iterdir()], ['output'])
            finally:
                if not completion.done():
                    completion.set_result({})
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)


class NativeDownloadCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.output = Path(self.directory.name) / 'output'
        self.output.write_bytes(b'previous complete target')
        self.started, self.release = asyncio.Event(), asyncio.Event()
        self.body = b'x' * 131072
        self.length = 8 * 1024 * 1024 * 1024
        self.range_mode = False
        self.head_pause = False
        self.requests = []
        self.handlers = set()
        self.downloads = []
        self.server = await asyncio.start_server(self.handle, '127.0.0.1', 0)
        address = f'http://127.0.0.1:{self.server.sockets[0].getsockname()[1]}'
        self.client = ALocalS3ClientAsync(address, timeout=30, disable_proxy=True)

    async def asyncTearDown(self):
        self.release.set()
        for task in self.downloads:
            if not task.done():
                task.cancel()
        if self.downloads:
            await asyncio.gather(*self.downloads, return_exceptions=True)
        await self.client.close()
        self.server.close()
        await self.server.wait_closed()
        if self.handlers:
            await asyncio.gather(*list(self.handlers), return_exceptions=True)
        self.directory.cleanup()

    async def handle(self, reader, writer):
        task = asyncio.current_task()
        self.handlers.add(task)
        try:
            raw = (await reader.readuntil(b'\r\n\r\n')).decode('ascii')
            method = raw.split()[0]
            self.requests.append(method)
            if method == 'HEAD':
                if self.head_pause:
                    self.started.set()
                    await self.release.wait()
                writer.write(f'HTTP/1.1 200 OK\r\nContent-Length: {self.length}\r\nETag: "test-version"\r\nConnection: close\r\n\r\n'.encode())
            else:
                status = '206 Partial Content' if self.range_mode else '200 OK'
                writer.write(f'HTTP/1.1 {status}\r\nContent-Length: {self.length}\r\nETag: "test-version"\r\nConnection: close\r\n\r\n'.encode())
                writer.write(self.body)
                await writer.drain()
                self.started.set()
                await self.release.wait()
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()
            self.handlers.discard(task)

    async def cancel_and_assert_released(self, task):
        self.downloads.append(task)
        await asyncio.wait_for(self.started.wait(), 3)
        start = asyncio.get_running_loop().time()
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=2)
        self.assertIn(task, done, 'cancellation did not finish while the remote body was paused')
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertLess(asyncio.get_running_loop().time() - start, 1)
        self.assertEqual(self.output.read_bytes(), b'previous complete target')
        # POSIX lock acquisition gives a direct ownership assertion, without a
        # grace sleep or dependence on the presence of a persistent lock file.
        import os
        if os.name != 'nt':
            import fcntl
            with Path(str(self.output) + '.alocals3.lock').open('a+b') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(lock, fcntl.LOCK_UN)
        for suffix in ('.alocals3.part', '.alocals3.json', '.alocals3.lock'):
            Path(str(self.output) + suffix).unlink(missing_ok=True)
        await asyncio.sleep(.02)
        self.assertEqual(sorted(p.name for p in Path(self.directory.name).iterdir()), ['output'])

    async def test_cancel_paused_large_body_drains_before_acknowledging(self):
        await self.cancel_and_assert_released(asyncio.create_task(
            self.client.get_object_to_file('bucket', 'key', self.output)))

    async def test_cancel_waiting_for_headers_drains_before_acknowledging(self):
        self.head_pause = True
        await self.cancel_and_assert_released(asyncio.create_task(
            self.client.get_object_to_file('bucket', 'key', self.output)))

    async def test_cancel_range_download_drains_before_acknowledging(self):
        self.range_mode = True
        await self.cancel_and_assert_released(asyncio.create_task(
            self.client.get_object_to_file('bucket', 'key', self.output, 'bytes=0-')))

    async def test_get_object_alias_cancellation_drains_before_acknowledging(self):
        await self.cancel_and_assert_released(asyncio.create_task(
            self.client.get_object('bucket', 'key', self.output)))

    async def test_cancellation_before_first_native_poll_performs_no_file_io(self):
        output = Path(self.directory.name) / 'not-created' / 'target'
        cancellation = self.client._client.download_cancellation()
        cancellation.cancel()
        operation = self.client._client.get_object_to_file(
            'bucket', 'key', str(output), None, True, 3, cancellation,
        )
        with self.assertRaisesRegex(RuntimeError, 'download cancelled'):
            await operation
        self.assertFalse(output.parent.exists())
        self.assertEqual(self.requests, [])

    async def test_public_cancel_at_native_future_creation_waits_for_ack(self):
        native = self.client._client

        class CancelAtStart:
            def download_cancellation(self):
                return native.download_cancellation()

            def get_object_to_file(self, *args):
                operation = native.get_object_to_file(*args)
                asyncio.current_task().cancel()
                return operation

        self.client._client = CancelAtStart()
        task = asyncio.create_task(self.client.get_object_to_file('bucket', 'key', self.output))
        self.downloads.append(task)
        done, _ = await asyncio.wait({task}, timeout=2)
        self.assertIn(task, done)
        with self.assertRaises(asyncio.CancelledError):
            await task
        for suffix in ('.alocals3.part', '.alocals3.json', '.alocals3.lock'):
            Path(str(self.output) + suffix).unlink(missing_ok=True)
        await asyncio.sleep(.02)
        self.assertEqual(sorted(p.name for p in Path(self.directory.name).iterdir()), ['output'])


if __name__ == '__main__':
    unittest.main()
