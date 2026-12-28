import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from orderbook_cache import OrderBookCache


class OrderBookCacheTests(unittest.TestCase):
    def test_refresh_stores_copy_and_returns_cache_hit_while_fresh(self):
        cache = OrderBookCache()
        source = {"bids": [{"price": "3.0"}], "asks": [{"price": "3.1"}]}
        calls = []

        def fetch():
            calls.append(1)
            return source

        first, fetched = cache.refresh("usdt-byn", fetch, max_age_seconds=2)
        source["bids"][0]["price"] = "0"
        second, fetched_again = cache.refresh("USDT-BYN", fetch, max_age_seconds=2)

        self.assertTrue(fetched)
        self.assertFalse(fetched_again)
        self.assertEqual(len(calls), 1)
        self.assertEqual(second["bids"][0]["price"], "3.0")
        self.assertEqual(first, second)

    def test_sequential_forced_refreshes_always_fetch_again(self):
        cache = OrderBookCache()
        calls = []

        def fetch():
            calls.append(len(calls) + 1)
            return {"bids": [{"price": str(calls[-1])}], "asks": [{"price": "4"}]}

        first, first_fetched = cache.refresh("USDT-BYN", fetch, max_age_seconds=0)
        second, second_fetched = cache.refresh("USDT-BYN", fetch, max_age_seconds=0)

        self.assertTrue(first_fetched)
        self.assertTrue(second_fetched)
        self.assertEqual(len(calls), 2)
        self.assertEqual(first["bids"][0]["price"], "1")
        self.assertEqual(second["bids"][0]["price"], "2")

    def test_expired_entry_is_refreshed(self):
        now = [10.0]
        cache = OrderBookCache(monotonic=lambda: now[0])
        calls = []

        def fetch():
            calls.append(len(calls) + 1)
            return {"bids": [{"price": str(calls[-1])}], "asks": [{"price": "4"}]}

        cache.refresh("LTC-USDT", fetch)
        now[0] = 13.0
        book, fetched = cache.refresh("LTC-USDT", fetch, max_age_seconds=2)

        self.assertTrue(fetched)
        self.assertEqual(book["bids"][0]["price"], "2")
        self.assertEqual(len(calls), 2)

    def test_concurrent_same_pair_refreshes_are_coalesced(self):
        cache = OrderBookCache()
        calls = []
        entered = threading.Event()

        def fetch():
            calls.append(1)
            entered.set()
            time.sleep(0.05)
            return {"bids": [{"price": "3"}], "asks": [{"price": "4"}]}

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(cache.refresh, "USDT-BYN", fetch, 1)
            self.assertTrue(entered.wait(1))
            second = pool.submit(cache.refresh, "USDT-BYN", fetch, 1)
            result_a = first.result(timeout=2)
            result_b = second.result(timeout=2)

        self.assertEqual(len(calls), 1)
        self.assertTrue(result_a[1])
        self.assertFalse(result_b[1])

    def test_concurrent_forced_refreshes_for_same_pair_are_coalesced(self):
        cache = OrderBookCache()
        calls = []
        entered = threading.Event()

        def fetch():
            calls.append(1)
            entered.set()
            time.sleep(0.05)
            return {"bids": [{"price": "3"}], "asks": [{"price": "4"}]}

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(cache.refresh, "USDT-BYN", fetch, 0)
            self.assertTrue(entered.wait(1))
            second = pool.submit(cache.refresh, "USDT-BYN", fetch, 0)
            result_a = first.result(timeout=2)
            result_b = second.result(timeout=2)

        self.assertEqual(len(calls), 1)
        self.assertTrue(result_a[1])
        self.assertFalse(result_b[1])

    def test_different_pairs_can_refresh_independently(self):
        cache = OrderBookCache()
        barrier = threading.Barrier(2)

        def fetch():
            barrier.wait(timeout=1)
            return {"bids": [{"price": "3"}], "asks": [{"price": "4"}]}

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(cache.refresh, "USDT-BYN", fetch)
            second = pool.submit(cache.refresh, "LTC-USDT", fetch)
            self.assertTrue(first.result(timeout=2)[1])
            self.assertTrue(second.result(timeout=2)[1])

    def test_empty_book_is_not_cached(self):
        cache = OrderBookCache()
        with self.assertRaisesRegex(ValueError, "Стакан пуст"):
            cache.refresh("USDT-BYN", lambda: {"bids": [], "asks": []})
        book, age = cache.get("USDT-BYN")
        self.assertIsNone(book)
        self.assertIsNone(age)


if __name__ == "__main__":
    unittest.main()
