import asyncio
import time

from schedule_controller.pilot import close_clients


class Client:
    def __init__(self, seconds, fail=False):
        self.seconds, self.fail, self.closed = seconds, fail, False

    async def close(self):
        await asyncio.sleep(self.seconds)
        if self.fail:
            raise ConnectionError("gone")
        self.closed = True


def test_clients_close_together_and_a_hanging_one_is_abandoned():
    # PC 1030 (2026-11-28): ~160 clients closed one by one kept a fenced worker in cleanup for over 30 minutes.
    clients = [Client(0.2) for _ in range(50)] + [Client(60), Client(0.05, fail=True)]
    started = time.monotonic()
    asyncio.run(close_clients(clients, seconds=0.5))
    assert time.monotonic() - started < 2
    assert all(c.closed for c in clients[:50])
