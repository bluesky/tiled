"""EXPERIMENTAL: the asynchronous ragged-array client.

`AsyncRaggedClient` mirrors `tiled.client.ragged.RaggedClient` over the
same protocol layer, returning `ragged.array` objects.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ...structures.core import structure_from_json
from ...structures.ragged import RaggedCompatibleType
from .._protocol.ragged import (
    RaggedReadRecipe,
    draft_request_patch_ragged_full,
    draft_request_write_ragged_block,
    draft_request_write_ragged_full,
)
from ..ragged import CommonRaggedClient
from ..utils import translating_patch_conflicts
from .base import AsyncBaseClient

if TYPE_CHECKING:
    import ragged


class AsyncRaggedClient(CommonRaggedClient, AsyncBaseClient):
    "Async client-side wrapper around a ragged array, returning `ragged.array` objects."

    async def write(self, array: RaggedCompatibleType, persist: bool = True) -> None:
        "Write a ragged array in full. See the synchronous `RaggedClient.write`."
        draft = draft_request_write_ragged_full(
            self.item["links"]["full"], array, persist
        )
        await self.context.send(draft)

    async def _write_block(
        self,
        array: RaggedCompatibleType,
        block: int | tuple[int, ...],
        persist: bool = True,
    ) -> None:
        """Overwrite one block of the array.

        Private: block-wise access exists to serve chunked uploads
        (`AsyncContainer.write_ragged` writes one block after another).
        """
        draft = draft_request_write_ragged_block(
            self.item["links"]["block"], block, array, persist
        )
        await self.context.send(draft)

    async def patch(
        self,
        array: RaggedCompatibleType,
        offset: int | tuple[int, ...],
        extend: bool = False,
        persist: bool = True,
    ) -> None:
        """Write data into a slice of an array, possibly extending the shape.

        See the synchronous `RaggedClient.patch` for details.
        """
        draft = draft_request_patch_ragged_full(
            self.item["links"]["full"], self.structure(), array, offset, extend, persist
        )
        with translating_patch_conflicts():
            response = await self.context.send(draft)
        # Update the cached structure.
        self._structure = structure_from_json(self.structure_family, response.json())

    async def read(self, slice: Any | None = None) -> ragged.array:
        "Read the entire array, or optionally a slice of it."
        recipe = RaggedReadRecipe.for_full(
            self.item["links"]["full"], self.structure(), slice
        )
        content = (await self.context.send(recipe.draft)).read()
        return recipe.parse_response(content)
