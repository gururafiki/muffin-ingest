"""Reports read two at a time come back in their own order (`lib.readers.in_order`)."""

import threading
import time

import pytest

from muffin_ingest_dagster.lib.readers import READERS, in_order


def test_two_are_read_at_once_and_each_answer_comes_with_its_item() -> None:
    """The first item answers last: order is the caller's, not the readers'. A barrier of two proves
    two were in hand together; a third at the same time would be one more than `READERS`."""
    together = threading.Barrier(READERS, timeout=5)
    at_once: list[int] = []
    running = 0
    lock = threading.Lock()

    def read(n: int) -> str:
        nonlocal running
        with lock:
            running += 1
            at_once.append(running)
        if n < READERS:
            together.wait()
        time.sleep(0.05 if n == 0 else 0.0)
        with lock:
            running -= 1
        return f"read {n}"

    assert list(in_order(read, range(6))) == [(n, f"read {n}") for n in range(6)]
    assert max(at_once) == READERS


def test_a_failure_is_raised_when_its_turn_comes() -> None:
    def read(n: int) -> int:
        if n == 2:
            raise ValueError("the third")
        return n

    answers = in_order(read, range(5))
    assert (next(answers), next(answers)) == ((0, 0), (1, 1))
    with pytest.raises(ValueError, match="the third"):
        next(answers)


def test_a_caller_that_stops_leaves_the_rest_unread() -> None:
    """A run at its time limit waits for the reads in hand and starts no more."""
    begun: list[int] = []

    def read(n: int) -> int:
        begun.append(n)
        time.sleep(0.02)
        return n

    answers = in_order(read, range(200))
    next(answers)
    answers.close()  # type: ignore[attr-defined]
    assert len(begun) < 20


def test_nothing_to_read_reads_nothing() -> None:
    assert list(in_order(lambda n: n, [])) == []
