#!/usr/bin/env python3
"""A TCP proxy that delays everything it forwards, to stand in for a distant host.

    delay_proxy.py LISTEN_PORT TARGET_PORT ONE_WAY_DELAY_MS

Listens on 127.0.0.1:LISTEN_PORT and forwards to 127.0.0.1:TARGET_PORT. Every chunk
is held for the given time in each direction, so a request and its reply take twice
that. It adds latency only; it does not limit bandwidth.
"""
import asyncio
import collections
import sys


async def pump(reader, writer, delay):
    """Forward reader to writer, releasing each chunk `delay` seconds after it came."""
    loop = asyncio.get_running_loop()
    held = collections.deque()

    def release():
        data = held.popleft()
        if data is None:
            try:
                writer.write_eof()
            except (OSError, RuntimeError):
                pass
        else:
            writer.write(data)

    try:
        while True:
            data = await reader.read(65536)
            # One timer per chunk; the queue keeps them in arrival order.
            held.append(data or None)
            loop.call_later(delay, release)
            if not data:
                break
    except (ConnectionError, OSError):
        pass


async def handle(client_reader, client_writer, target_port, delay):
    try:
        server_reader, server_writer = await asyncio.open_connection("127.0.0.1", target_port)
    except OSError:
        client_writer.close()
        return
    await asyncio.gather(
        pump(client_reader, server_writer, delay),
        pump(server_reader, client_writer, delay),
    )
    # Let the last delayed chunks go out before closing.
    await asyncio.sleep(delay + 0.2)
    for w in (client_writer, server_writer):
        try:
            w.close()
        except OSError:
            pass


async def main():
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    listen_port, target_port = int(sys.argv[1]), int(sys.argv[2])
    delay = float(sys.argv[3]) / 1000.0
    server = await asyncio.start_server(
        lambda r, w: handle(r, w, target_port, delay), "127.0.0.1", listen_port
    )
    print(f"proxy 127.0.0.1:{listen_port} -> 127.0.0.1:{target_port}, {delay * 1000:g} ms each way", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
