"""Typed routes, one module per Discord API resource.

Each module defines ``Transport`` subclasses holding the routes of one resource. Routes sent
with the bot token live in ``...Endpoints`` classes, which :class:`~luna.rest.HTTPClient`
combines; routes that need a user's OAuth2 token live in ``...UserEndpoints`` classes, which
:class:`~luna.rest.OAuth2Client` combines.
"""

# The resource modules are imported by luna.rest.client; the package itself re-exports nothing.
__all__: tuple[str, ...] = ()
