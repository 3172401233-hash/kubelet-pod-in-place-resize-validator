import unittest

from pod_resize_validator.capacity import NodeCapacityLedger
from pod_resize_validator.errors import CapacityInfeasible
from pod_resize_validator.units import ResourceSpec, mib


class NodeCapacityLedgerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.ledger = NodeCapacityLedger()
        self.capacity = ResourceSpec(1000, mib(1024))
        self.ledger.add_node("node-a", self.capacity)

    def test_admission_enforces_allocatable(self) -> None:
        self.ledger.admit_pod(
            "node-a", "p1", 1, ResourceSpec(400, mib(512)), now=0.0
        )
        with self.assertRaises(CapacityInfeasible):
            self.ledger.admit_pod(
                "node-a", "p2", 1, ResourceSpec(700, mib(600)), now=0.1
            )
        self.assertEqual(self.ledger.audit(), [])
        self.assertIsNone(self.ledger.get_reservation("node-a", "p2"))

    def test_downsize_hold_keeps_old_footprint_until_commit(self) -> None:
        old_request = ResourceSpec(400, mib(512))
        self.ledger.admit_pod("node-a", "web", 1, old_request, now=0.0)
        target = ResourceSpec(200, mib(256))
        hold = self.ledger.prepare_resize(
            "node-a", "web", "tx-1", target, 2, now=0.1
        )
        self.assertEqual(hold.accounted, old_request)
        self.assertEqual(self.ledger.total_reserved("node-a"), old_request)

        with self.assertRaises(CapacityInfeasible):
            self.ledger.admit_pod(
                "node-a", "burst", 1, ResourceSpec(700, mib(600)), now=0.2
            )

        self.ledger.commit_resize("node-a", "web", 2, target, now=0.3)
        self.assertEqual(
            self.ledger.total_reserved("node-a"), ResourceSpec(200, mib(256))
        )
        self.ledger.admit_pod(
            "node-a", "burst", 1, ResourceSpec(700, mib(600)), now=0.4
        )
        self.assertEqual(self.ledger.audit(), [])

    def test_upresize_capacity_failure_leaves_committed_reservation(self) -> None:
        old_request = ResourceSpec(400, mib(512))
        self.ledger.admit_pod("node-a", "web", 1, old_request, now=0.0)
        with self.assertRaises(CapacityInfeasible):
            self.ledger.prepare_resize(
                "node-a",
                "web",
                "tx-2",
                ResourceSpec(1200, mib(2048)),
                2,
                now=0.1,
            )
        reservation = self.ledger.get_reservation("node-a", "web")
        assert reservation is not None
        self.assertEqual(reservation.state.value, "committed")
        self.assertEqual(reservation.request, old_request)
        self.assertEqual(self.ledger.audit(), [])

    def test_rollback_restores_runnable_request(self) -> None:
        old_request = ResourceSpec(400, mib(512))
        self.ledger.admit_pod("node-a", "web", 1, old_request, now=0.0)
        target = ResourceSpec(800, mib(1024))
        self.ledger.prepare_resize("node-a", "web", "tx-3", target, 2, now=0.1)
        self.ledger.rollback_resize(
            "node-a", "web", 3, old_request, now=0.2, transaction_id="tx-3"
        )
        reservation = self.ledger.get_reservation("node-a", "web")
        assert reservation is not None
        self.assertEqual(reservation.generation_seq, 3)
        self.assertEqual(reservation.accounted, old_request)
        self.assertEqual(self.ledger.audit(), [])


if __name__ == "__main__":
    unittest.main()
