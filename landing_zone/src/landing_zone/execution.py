"""Bounded parallel execution with explicit fail-fast accounting."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait

from landing_zone.models import ItemResult


def is_terminal(item: ItemResult) -> bool:
    """Return True when fail-fast should stop submitting new work."""

    return item.status in {"failed", "conflict"}


def map_bounded[T](
    fn: Callable[[T], ItemResult],
    items: Sequence[T] | Iterable[T],
    max_workers: int,
    fail_fast: bool,
    *,
    on_cancelled: Callable[[T], ItemResult],
    on_unprocessed: Callable[[T], ItemResult],
    on_error: Callable[[T, BaseException], ItemResult],
) -> list[ItemResult]:
    """Run ``fn`` with at most ``max_workers`` tasks in flight.

    After a terminal result, no further work is submitted. Tasks that have not
    started are cancelled. Tasks already running are collected. Items never
    submitted are reported as unprocessed.
    """

    pending = list(items)
    if not pending:
        return []
    workers = max(1, max_workers)
    if workers == 1 or len(pending) == 1:
        return _run_sequential(fn, pending, fail_fast, on_unprocessed, on_error)

    results: list[ItemResult] = []
    index = 0
    stop = False
    with ThreadPoolExecutor(max_workers=workers) as pool:
        inflight: dict[Future[ItemResult], T] = {}

        def submit_next() -> bool:
            nonlocal index
            if stop or index >= len(pending):
                return False
            item = pending[index]
            index += 1
            inflight[pool.submit(_guard, fn, item, on_error)] = item
            return True

        for _ in range(workers):
            if not submit_next():
                break
        while inflight:
            done, _ = wait(set(inflight), return_when=FIRST_COMPLETED)
            for future in done:
                item = inflight.pop(future)
                if future.cancelled():
                    results.append(on_cancelled(item))
                    continue
                result = future.result()
                results.append(result)
                if fail_fast and is_terminal(result):
                    stop = True
            if stop:
                for future, item in list(inflight.items()):
                    if future.cancel():
                        inflight.pop(future)
                        results.append(on_cancelled(item))
            else:
                submit_next()
    while index < len(pending):
        results.append(on_unprocessed(pending[index]))
        index += 1
    return results


def _run_sequential(fn, items, fail_fast, on_unprocessed, on_error) -> list[ItemResult]:
    results: list[ItemResult] = []
    stop = False
    for item in items:
        if stop:
            results.append(on_unprocessed(item))
            continue
        result = _guard(fn, item, on_error)
        results.append(result)
        if fail_fast and is_terminal(result):
            stop = True
    return results


def _guard(fn, item, on_error) -> ItemResult:
    try:
        return fn(item)
    except Exception as exc:
        return on_error(item, exc)
