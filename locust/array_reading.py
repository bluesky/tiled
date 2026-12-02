"""
Array reading acceptance test for Tiled: random regions of a multidimensional array

Needs no pre-registered data: on startup it writes one seeded 3D array into a test
container, then reads random 2D regions of it at doubling sizes, plus whole 2D
planes. Runs against a throwaway server:

    uv run tiled serve catalog --host 0.0.0.0 --port 8000 --api-key secret --temp --init

then, from the locust/ folder

    uv run locust -f array_reading.py --host http://localhost:8000 \
        --headless -u 20 -r 2 -t 3m --only-summary

The run fails (exit code 1) if more than --max-failure-ratio of all requests fail
(see common.py), so it can gate a nightly CI job or a release.
"""

import random

import numpy as np
from common import add_failure_ratio_argument, check_failure_ratio

from locust import HttpUser, between, events, task
from tiled.client import from_uri

# edge length of the last two axes of the test array, in elements. Bounds the random
# offsets, so it must be at least the biggest SIZE; 2880 leaves room to place even
# the biggest region at many positions
EDGE = 2880

# length of the first axis. Two planes are enough for the random plane index to
# matter, and keep the upload at startup small (2 x 2880 x 2880 x 4 B = 66 MB)
N_PLANES = 2
ARRAY_KEY = "array"

# region edge lengths in elements - doubling from 10, so they sit evenly on a log axis
SIZES = [10, 20, 40, 80, 160, 320, 640, 1280]


@events.init_command_line_parser.add_listener
def _(parser) -> None:
    parser.add_argument(
        "--api-key",
        type=str,
        default="secret",
        help="API key for Tiled authentication (default: secret)",
    )
    parser.add_argument(
        "--container-name",
        type=str,
        default="locust_array_reading",
        help="Container the test array is written to (default: locust_array_reading)",
    )
    add_failure_ratio_argument(parser)


# registered here rather than in common.py, so importing common has no side effects
events.quitting.add_listener(check_failure_ratio)


# event listener: locust hook that runs once when the run starts, before any user
# is spawned. environment - locust's shared object across all users
@events.init.add_listener
def create_test_array(environment, **kwargs) -> None:
    """Write one seeded 3D array once, then share its location with all users

    Fixed seed, so the bytes are identical on every run and every machine. Random
    values, so nothing compresses and every requested byte really has to be read
    """
    if environment.host is None:
        raise ValueError("Host must be specified with --host")

    options = environment.parsed_options
    root = from_uri(environment.host, api_key=options.api_key)
    if options.container_name not in root:
        root.create_container(options.container_name)
    container = root[options.container_name]

    if ARRAY_KEY not in container:
        # rng = random number generator
        rng = np.random.default_rng(0)
        shape = (N_PLANES, EDGE, EDGE)
        array = rng.integers(0, 2**32, shape, dtype="uint32")
        container.write_array(array, key=ARRAY_KEY)

    environment.container = options.container_name
    environment.arrays = [(ARRAY_KEY, N_PLANES)]
    root.logout()


def region_url(
    container: str, name: str, plane: int, row: int, column: int, size: int
) -> str:
    """Build the URL for a SIZE x SIZE region of one 2D plane

    The plane index is pinned as the first slice term; otherwise a 2-term slice
    would run along the first axis and return far more bytes than the size suggests
    """
    return (
        f"/api/v1/array/full/{container}/{name}"
        f"?slice={plane},{row}:{row + size},{column}:{column + size}"
    )


def make_region_task(size: int):
    """Factory function, so each generated task is forced to use its own size

    locust tasks have to be class methods, so a loop inside one task would show up as
    a single entry; one generated task per size gives one row per size in the stats

    Expects the user to carry `self.container` and `self.arrays`
    """

    @task
    def read_random_region(self) -> None:
        """Fetch a random SIZE x SIZE region from a random plane of a random array

        Random position, so consecutive requests rarely ask for the same bytes.
        The array is small enough to sit in the server's page cache, so this tests
        that reading works under load, not how fast the storage is

        Subtracting size from the row/column draw keeps the region inside the
        plane, so every request is exactly size x size
        """
        name, n_planes = random.choice(self.arrays)
        plane = random.randrange(n_planes)
        rdm_row = random.randint(0, EDGE - size)
        rdm_column = random.randint(0, EDGE - size)
        self.client.get(
            region_url(self.container, name, plane, rdm_row, rdm_column, size),
            name=f"region {size}x{size}",
        )

    return read_random_region


class TiledArrayReadingUser(HttpUser):
    """
    Reads a random region of a random plane of the test array per request

    Grabs the array location off 'environment' from `create_test_array`
    """

    wait_time = between(1, 3)

    def on_start(self) -> None:
        api_key = self.environment.parsed_options.api_key
        self.client.headers["Authorization"] = f"apikey {api_key}"
        self.container = self.environment.container
        self.arrays = self.environment.arrays

    for _size in SIZES:
        locals()[f"read_region_{_size}"] = make_region_task(_size)

    @task
    def read_full_plane(self) -> None:
        """Fetch one whole 2D plane - the largest single-request payload

        The comparison point for the regions: what a client would have to download
        without server-side slicing
        """
        name, n_planes = random.choice(self.arrays)
        plane = random.randrange(n_planes)
        self.client.get(
            f"/api/v1/array/full/{self.container}/{name}?slice={plane}",
            name="full plane",
        )
