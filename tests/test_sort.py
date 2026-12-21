import random
import string
import uuid

import numpy
import pytest

from tiled.adapters.array import ArrayAdapter
from tiled.adapters.mapping import MapAdapter
from tiled.client import ASCENDING, DESCENDING, Context, from_context
from tiled.server.app import build_app

sorted_letters = list(string.ascii_lowercase)[:10]
repeated_letters = ["a", "b"] * 5
sorted_numbers = list(range(10))
letters = sorted_letters.copy()
numbers = sorted_numbers.copy()
seed = random.Random(0)  # deterministic
seed.shuffle(letters)
seed.shuffle(numbers)

tree = MapAdapter(
    {
        str(uuid.uuid4()): ArrayAdapter.from_array(
            numpy.arange(10),
            metadata={
                "letter": letter,
                "number": number,
                "repeated_letter": repeated_letter,
            },
        )
        for letter, number, repeated_letter in zip(letters, numbers, repeated_letters)
    }
)


@pytest.fixture(scope="module")
def client():
    app = build_app(tree)
    with Context.from_app(app) as context:
        client = from_context(context)
        yield client


@pytest.mark.parametrize(
    "key, sorted_list",
    [
        ("letter", sorted_letters),
        ("number", sorted_numbers),
    ],
)
def test_sort(client, key, sorted_list):
    unsorted = [node.metadata[key] for node in client.values()]
    assert unsorted != sorted_list
    sorted_ascending = [node.metadata[key] for node in client.sort((key, 1)).values()]
    assert sorted_ascending == sorted_list
    sorted_descending = [node.metadata[key] for node in client.sort((key, -1)).values()]
    assert sorted_descending == list(reversed(sorted_list))
    # The named directions are synonyms of 1 and -1.
    for named, direction in [(ASCENDING, 1), (DESCENDING, -1)]:
        by_name = client.sort((key, named))
        assert by_name.sorting == [(key, direction)]
        assert list(by_name) == list(client.sort((key, direction)))


def test_sorted_listing_in_several_pages(client):
    by_letter = client.sort(("letter", 1))
    expected = list(by_letter)  # one page
    assert len(expected) > 3
    assert list(by_letter.keys().page_size(3)) == expected
    assert [key for key, _ in by_letter.items().page_size(3)] == expected


def test_sort_two_columns(client):
    # Sort by (repeated) letter, then by number.
    client_sorted = client.sort(("repeated_letter", 1), ("number", 1))
    letters_ = [node.metadata["repeated_letter"] for node in client_sorted.values()]
    numbers_ = [node.metadata["number"] for node in client_sorted.values()]
    # Letters are sorted.
    assert letters_ == ["a"] * 5 + ["b"] * 5
    # Numbers *within* each block of letters are sorted
    assert sorted(numbers_[:5]) == numbers_[:5]
    assert sorted(numbers_[5:]) == numbers_[5:]
    # but not sorted overall.
    assert not sorted(numbers_) == numbers_


def test_sort_sparse():
    """
    Sort where the key only present on some nodes.
    """
    tree = MapAdapter(
        {
            "yes1": ArrayAdapter.from_array(numpy.arange(10), metadata={"stuff": "a"}),
            "no1": ArrayAdapter.from_array(numpy.arange(10), metadata={}),
            "yes2": ArrayAdapter.from_array(numpy.arange(10), metadata={"stuff": "b"}),
            "no2": ArrayAdapter.from_array(numpy.arange(10), metadata={}),
        }
    )
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client_sorted = client.sort(("stuff", 1))
        assert list(client_sorted)[:2] == ["yes1", "yes2"]


def test_sort_missing():
    """
    Sort where the key not present on any node.
    """
    tree = MapAdapter(
        {
            "no1": ArrayAdapter.from_array(numpy.arange(10), metadata={}),
            "no2": ArrayAdapter.from_array(numpy.arange(10), metadata={}),
        }
    )
    with Context.from_app(build_app(tree)) as context:
        client = from_context(context)
        client_sorted = client.sort(("stuff", 1))
        list(client_sorted)  # Just check for no errors.


def test_empty_sort_param_ignored(client):
    """An empty sort= query parameter (sent by old clients) is silently ignored.

    Old tiled client versions serialised the default sort as sort= (empty string).
    The server should treat this identically to the parameter being absent rather
    than returning a 422.
    """
    app = build_app(tree)
    with Context.from_app(app) as context:
        http_client = context.http_client
        # Simulate old client behaviour: send sort= explicitly.
        response = http_client.get(
            str(context.api_uri) + "search/",
            params={"sort": ""},
        )
        assert response.status_code == 200, response.text
