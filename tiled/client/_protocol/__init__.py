"""Pure, I/O-free protocol knowledge shared by the Tiled client shells.

The modules in this package hold the client's protocol knowledge -- request
builders, response parsers, and the failure predicates of the create flow --
as pure functions and dataclasses with no I/O. The client classes ("shells")
turn request drafts into actual HTTP requests, own
retries/throttling/progress reporting, and interpret responses with the
matching parser functions. Keeping this layer
pure makes it directly unit-testable and shareable between synchronous and
asynchronous client implementations. Nothing in this package imports the
HTTP library: drafts are plain data (strings, dicts, bytes), and responses
reach the parsers as bytes or parsed JSON. One thing does depend on the HTTP
library: telling what a failed request may have done on the server. That
classification (`FailureKind`, `classify_failure`) lives in
`tiled.client.utils`, next to the retry predicates built on it, and the
create flow's predicates here consult it.

The division of labor: this package describes what goes on the wire, as
pure functions of explicit inputs (a link, a structure, data). A client
method (a "shell" method) builds its request by calling one of these
functions with the client's own link and structure, sends it, and hands the
response to the matching parser. For example, a read is three steps in one
place:

    recipe = SparseReadRecipe.for_full(link, structure, slice)   # build
    content = self._send(recipe.draft).read()                    # send
    return recipe.parse_response(content)                        # parse

The synchronous and asynchronous clients differ only in the middle step.
Checks that depend on the node's structure (e.g. that data fits the dtype
and shape of an array) live in the builders, which take the structure as
an argument, so both clients apply them. The `Common*` classes hold what
the two clients share that is not a request: the item and its accessors
(`shape`, `dtype`, ...), and the merges of a response into that state.

Each layer changes for its own reason: a change to the server API lands
here, and a change to transport behavior (retries, throttling,
concurrency) lands in the shells. A builder is a function of plain values
(a link, a structure, data), testable byte-for-byte without constructing a
client.

Three levels of description are used, by convention:

- A `RequestDraft` describes exactly one HTTP request, fully determined and
  pre-encoded, including its retry policy (`RetryPolicy`). Builders named
  `draft_request_<verb>_<family>_<endpoint>`
  (e.g. `draft_request_write_array_block`) return one; builders that live as
  methods on a class carrying their shared parameters drop only the
  `<family>` part -- the class supplies the family, and the name keeps the
  verb (e.g. `ChildrenSearchBuilder.draft_request_read_page`). Operations with
  nothing to decode and no short-circuit need nothing more (e.g. write operations).
  There is exactly one draft class: family semantics live in the builder modules,
  shared wire mechanics live on `RequestDraft` itself (query folding, `get_or_post`),
  and nothing downstream dispatches on a draft's family -- that uniformity is what
  allows a single executor per shell (`send_request_draft`).

- A `*Builder` dataclass bundles, for one resource, the draft definitions
  of several related operations and the matching response parsers, and
  holds the parameters computed once per resource (e.g.
  `PaginatedCollectionBuilder` for one paginated collection endpoint,
  specialized by `ChildrenSearchBuilder` for a container's
  searched/sorted children). Parsers are named `parse_response_<suffix>`
  with the suffix of the `draft_request_<verb>_<suffix>` they decode
  (e.g. `parse_response_count` for `draft_request_count`). Unlike a
  recipe, a builder describes no single operation: each draft it
  produces stands alone.

- A `*Recipe` dataclass (e.g. `ArrayReadRecipe`, `CreateNodeRecipe`)
  describes one logical operation as a whole: the draft(s) of request(s) to
  send -- keyed by their place in the operation -- plus the pure values
  needed to interpret the responses (e.g. `dtype` and chunk tiling for
  decoding and assembly) or to carry the operation across attempts (the
  create flow's adoption guard and failure predicates). Classmethod
  constructors named `for_*` (after the endpoint or operation they
  describe) build one; the shells carry it out. A recipe whose decode
  parameters live wholly on itself exposes a `parse_response(content)`
  method (sparse, awkward, ragged, table); the array decode is a
  `parse_response` staticmethod that takes the decode parameters as
  arguments, so dask tasks can carry per-draft primitives and reference
  it by qualified name without embedding the recipe. A recipe holds plain `RequestDraft`s directly
  (possibly with no entry at all where the result can be constructed
  without a request); recipes are never nested.

Module map: `request.py` (the draft, retry policy, link derivation, generic
GET/DELETE builders), `search.py` (paginated collections, children search,
deep search), `node.py` (node fetch/metadata mutation, create,
assets), `dataset.py` (pure planning for assembling xarray datasets from
a node's children), and one module per structure family (`array.py`,
`table.py`, `sparse.py`, `awkward.py`, `ragged.py`).
"""
