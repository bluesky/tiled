"""EXPERIMENTAL: the asynchronous awkward-array client.

`AsyncAwkwardClient` mirrors `tiled.client.awkward.AwkwardClient` over the
same protocol layer, returning `awkward.Array` objects.
"""

from __future__ import annotations

from .._protocol.awkward import AwkwardReadRecipe, draft_request_write_awkward_full
from ..awkward import CommonAwkwardClient
from .base import AsyncBaseClient


class AsyncAwkwardClient(CommonAwkwardClient, AsyncBaseClient):
    async def write(self, container) -> None:
        draft = draft_request_write_awkward_full(
            self.item["links"]["full"], self.structure(), container
        )
        await self.context.send(draft)

    async def read(self, slice=...):
        "Read the array, or optionally a slice of it (fetching only touched buffers)."
        recipe = AwkwardReadRecipe.for_buffers(
            self.item["links"]["buffers"], self.structure(), slice
        )
        content = (await self.context.send(recipe.draft)).read()
        return recipe.parse_response(content)
