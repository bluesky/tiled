"""EXPERIMENTAL: the asynchronous sparse (COO) array client.

`AsyncSparseClient` mirrors `tiled.client.sparse.SparseClient` over the
same protocol layer, returning `sparse.COO` arrays.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .._protocol.sparse import SparseReadRecipe, draft_request_write_sparse_full
from ..sparse import CommonSparseClient
from .base import AsyncBaseClient

if TYPE_CHECKING:
    import sparse
    from numpy.typing import NDArray


class AsyncSparseClient(CommonSparseClient, AsyncBaseClient):
    "Async client-side wrapper around a sparse array, returning `sparse.COO` arrays."

    async def read(self, slice: Any = None) -> sparse.COO:
        "Read the entire array, or optionally a slice of it."
        recipe = SparseReadRecipe.for_full(
            self.item["links"]["full"], self.structure(), slice
        )
        content = (await self.context.send(recipe.draft)).read()
        return recipe.parse_response(content)

    async def todense(self, *args: Any, **kwargs: Any) -> NDArray[Any]:
        "Return a dense numpy array. May be large."
        dense: NDArray[Any] = (await self.read()).todense(*args, **kwargs)
        return dense

    async def write(self, coords: Any, data: Any) -> None:
        draft = draft_request_write_sparse_full(
            self.item["links"]["full"], coords, data
        )
        await self.context.send(draft)
