from __future__ import annotations

from luna.models import Gateway, GatewayBot
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder

__all__ = ("GatewayEndpoints",)

_gateway = decoder(Gateway)
_gateway_bot = decoder(GatewayBot)


class GatewayEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_gateway(self) -> Gateway:
        return _gateway.decode(await self.raw(Route.of("GET", "/gateway"), authenticated=False))

    async def get_gateway_bot(self) -> GatewayBot:
        return _gateway_bot.decode(await self.raw(Route.of("GET", "/gateway/bot")))
