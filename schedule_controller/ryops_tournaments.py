"""PC-worker side of RYOPS SNG/MTT play. RyopsClient reports a tournament in BluffPoker's fields, so registration,
table moves, standings and the end work like there; only the differences are here."""
from __future__ import annotations

from .bluffpoker_tournaments import BluffPokerTournaments


class RyopsTournaments(BluffPokerTournaments):
    key = staticmethod(int)

    async def unregister(self, tid) -> None:
        await self.client.unregister_tournament(tid)
        self.forget(tid)
        self.log.info("UNREGISTERED %s tournament=%s", self.policy["Username"], tid)

    def refresh_table_info(self, tid):
        super().refresh_table_info(tid)
        table = (self.active.get(tid) or {}).get("table")
        if table:
            self.client.tables[table].setdefault("mp", self.client.tournaments.get(tid, {}).get("TournamentNbSeatsPerTable", 0))
