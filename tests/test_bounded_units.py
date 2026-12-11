import unittest

from pod_resize_validator.bounded import BoundedLRUMap, BoundedMap, BoundedRing
from pod_resize_validator.errors import MemoryCapExceeded
from pod_resize_validator.units import ResourceSpec, mib


class ResourceSpecTest(unittest.TestCase):
    def test_arithmetic_and_capacity(self) -> None:
        first = ResourceSpec(1000, mib(1024))
        second = ResourceSpec(250, mib(256))
        total = first + second
        self.assertEqual(total.cpu_millis, 1250)
        self.assertEqual(total.memory_bytes, mib(1280))
        self.assertEqual(first - second, ResourceSpec(750, mib(768)))
        self.assertTrue(total.fits_within(ResourceSpec(2000, mib(2048))))
        self.assertFalse(total.fits_within(ResourceSpec(1000, mib(2048))))
        self.assertEqual(
            first.max_components(second),
            ResourceSpec(1000, mib(1024)),
        )

    def test_invalid_quantities(self) -> None:
        with self.assertRaises(ValueError):
            ResourceSpec(-1, 0)
        with self.assertRaises(TypeError):
            ResourceSpec(1.5, 0)  # type: ignore[arg-type]


class BoundedStoreTest(unittest.TestCase):
    def test_map_entry_and_byte_caps(self) -> None:
        store = BoundedMap("test-map", max_entries=2, max_bytes=10_000)
        store.put("a", {"value": 1})
        store.put("b", {"value": 2})
        with self.assertRaises(MemoryCapExceeded):
            store.put("c", {"value": 3})
        with self.assertRaises(MemoryCapExceeded):
            BoundedMap("byte-map", 10, max_bytes=80).put("k", "x" * 200)

    def test_ring_evicts_old_records(self) -> None:
        ring = BoundedRing("test-ring", max_entries=2, max_bytes=100_000)
        for index in range(5):
            ring.append({"index": index})
        self.assertEqual(len(ring), 2)
        self.assertEqual(ring.evicted, 3)
        self.assertEqual([item["index"] for item in ring.snapshot()], [3, 4])
        self.assertTrue(ring.usage()["within_caps"])

    def test_lru_map_evicts_least_recently_used(self) -> None:
        store = BoundedLRUMap("test-lru", max_entries=2)
        store.put("a", 1)
        store.put("b", 2)
        self.assertEqual(store.get("a"), 1)
        store.put("c", 3)
        self.assertNotIn("b", store)
        self.assertIn("a", store)
        self.assertIn("c", store)
        self.assertEqual(store.evicted, 1)


if __name__ == "__main__":
    unittest.main()
