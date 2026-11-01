from __future__ import annotations

from luna._native import RestClient
from luna.rest.endpoints.applications import ApplicationUserEndpoints
from luna.rest.endpoints.commands import CommandUserEndpoints
from luna.rest.endpoints.lobbies import LobbyUserEndpoints
from luna.rest.endpoints.members import MemberUserEndpoints
from luna.rest.endpoints.users import ConnectionUserEndpoints, CurrentUserEndpoints

__all__ = ("OAuth2Client",)


class OAuth2Client(
    CurrentUserEndpoints,
    ConnectionUserEndpoints,
    MemberUserEndpoints,
    ApplicationUserEndpoints,
    CommandUserEndpoints,
    LobbyUserEndpoints,
):
    """Routes sent with a user's OAuth2 access token. Get one from :meth:`HTTPClient.oauth2`.

    Which routes succeed depends on the scopes the user granted. The token is a credential:
    it is sent only in the ``Authorization`` header and never included in ``repr``.
    """

    __slots__: tuple[str, ...] = ()

    def __init__(self, native: RestClient, access_token: str) -> None:
        if not access_token.strip():
            raise ValueError("access_token is empty")
        super().__init__(native, bearer=access_token)
