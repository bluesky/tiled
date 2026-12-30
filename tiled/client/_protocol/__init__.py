"""Protocol knowledge of the Tiled client, as pure functions with no I/O.

This package describes what goes on the wire: request builders, response
parsers, and the failure predicates of the create flow. Each is a pure
function (or a frozen dataclass) of explicit inputs: a link, a structure,
data. The client classes ("shells") send the requests and own retries,
throttling, and progress reporting. A method of a shell is three steps in
one place:

    recipe = SparseReadRecipe.for_full(link, structure, slice)   # build
    content = self._send(recipe.draft).read()                    # send
    return recipe.parse_response(content)                        # parse

The synchronous and asynchronous clients differ only in the middle step, so
they share this package. Checks that depend on a node's structure (e.g. that
data fits the dtype and shape of an array) live in the builders, so both
clients apply them. What the two clients share that is not a request -- the
item, its accessors (`shape`, `dtype`, ...), and the merges of a response
into that state -- is in the `Common*` classes of `tiled.client`.

A change to the server API lands here. A change to transport behavior
(retries, throttling, concurrency) lands in the shells.

Nothing here imports the HTTP library. Drafts are plain data (strings,
dicts, bytes), and responses reach the parsers as bytes or parsed JSON. The
one thing that needs the HTTP library is classifying a failed request by
what it may have done on the server (`FailureKind`, `classify_failure`).
That lives in `tiled.client.utils`, next to the retry predicates built on
it, and the create flow's predicates here use it.

Requests are described at three levels:

- A `RequestDraft` is one HTTP request, fully determined and pre-encoded,
  with its retry policy (`RetryPolicy`). The functions that return one are
  named `draft_request_<verb>_<family>_<endpoint>`
  (e.g. `draft_request_write_array_block`). As methods of a class they drop
  the `<family>` part, which the class supplies
  (e.g. `ChildrenSearchBuilder.draft_request_read_page`). An operation with
  nothing to decode, such as a write, needs nothing more. There is one draft
  class for all families, and nothing downstream looks at the family of a
  draft, so each shell has a single executor (`send_request_draft`).

- A `*Builder` dataclass drafts the requests of several related operations
  on one resource, and parses their responses. It holds the parameters that
  are computed once per resource (e.g. the encoded queries of a search). A
  parser is named `parse_response_<suffix>` after the
  `draft_request_<verb>_<suffix>` whose response it decodes
  (e.g. `parse_response_count` for `draft_request_count`). Each draft of a
  builder stands alone.

- A `*Recipe` dataclass (e.g. `ArrayReadRecipe`, `CreateNodeRecipe`)
  describes one operation as a whole: its draft(s), plus the values needed
  to interpret the responses (e.g. the dtype and tiling of an array read) or
  to carry the operation across attempts (the create flow). Classmethods
  named `for_*` build one, and the shells carry it out. A read recipe has a
  `parse_response` method. The array recipe's is a staticmethod that takes
  the dtype and shape as arguments, so that a dask task can refer to it
  without holding the recipe. Recipes are never nested.

Modules: `request.py` (the draft, the retry policy, link derivation, generic
GET and DELETE drafts), `search.py` (paginated collections, children search,
deep search), `node.py` (fetching a node, metadata changes, create, assets),
`dataset.py` (planning the assembly of an xarray dataset from a node's
children), and one module per structure family (`array.py`, `table.py`,
`sparse.py`, `awkward.py`, `ragged.py`).
"""
