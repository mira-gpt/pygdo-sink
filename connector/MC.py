from gdo.core.Connector import Connector


class MC(Connector):
    """Reserved MiraConnect server identity; no transport yet."""

    async def gdo_connect(self) -> bool:
        return False
