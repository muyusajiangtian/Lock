import unittest
import threading
import time
from collections import deque

from exceptions import DeadlockError
from lock_manager import LockManager
from deadlock_detector import DeadlockDetector


class TestExceptions(unittest.TestCase):
    def test_deadlock_error_message(self):
        error = DeadlockError(42)
        self.assertEqual(error.tx_id, 42)
        self.assertIn("Transaction 42", str(error))

    def test_deadlock_error_custom_message(self):
        error = DeadlockError(10, "Custom deadlock message")
        self.assertIn("Custom deadlock message", str(error))


class TestDeadlockDetector(unittest.TestCase):
    def setUp(self):
        self.detector = DeadlockDetector(scan_interval=0.1)

    def tearDown(self):
        self.detector.stop()

    def test_add_and_remove_wait_edges(self):
        self.detector.add_wait_edge(1, 2)
        self.detector.add_wait_edge(2, 3)

        graph = self.detector.get_wait_for_graph()
        self.assertIn(1, graph)
        self.assertIn(2, graph)
        self.assertIn(2, graph[1])
        self.assertIn(3, graph[2])

        self.detector.remove_wait_edge(1, 2)
        graph = self.detector.get_wait_for_graph()
        self.assertNotIn(1, graph)

    def test_remove_transaction(self):
        self.detector.add_wait_edge(1, 2)
        self.detector.add_wait_edge(2, 3)
        self.detector.add_wait_edge(3, 2)

        self.detector.remove_transaction(2)
        graph = self.detector.get_wait_for_graph()
        self.assertNotIn(2, graph)
        self.assertNotIn(2, graph.get(1, set()))
        self.assertNotIn(2, graph.get(3, set()))

    def test_simple_cycle_detection(self):
        self.detector.add_wait_edge(1, 2)
        self.detector.add_wait_edge(2, 1)

        self.detector.start()
        time.sleep(0.5)

        graph = self.detector.get_wait_for_graph()
        self.assertFalse(1 in graph or 2 in graph)

    def test_three_node_cycle(self):
        self.detector.add_wait_edge(1, 2)
        self.detector.add_wait_edge(2, 3)
        self.detector.add_wait_edge(3, 1)

        self.detector.start()
        time.sleep(0.5)

        graph = self.detector.get_wait_for_graph()
        self.assertFalse(1 in graph or 2 in graph or 3 in graph)

    def test_victim_selection_min_tx_id(self):
        detected_victim = None

        def callback(victim):
            nonlocal detected_victim
            detected_victim = victim

        self.detector.add_wait_edge(5, 10)
        self.detector.add_wait_edge(10, 5)
        self.detector.start(deadlock_callback=callback)

        time.sleep(0.5)

        self.assertEqual(detected_victim, 5)


class TestLockManagerBasic(unittest.TestCase):
    def setUp(self):
        self.lock_manager = LockManager()

    def tearDown(self):
        self.lock_manager.shutdown()

    def test_acquire_unacquired_lock(self):
        result = self.lock_manager.lock(1, "resource1")
        self.assertTrue(result)
        self.assertEqual(self.lock_manager.get_holder("resource1"), 1)

    def test_acquire_already_held_lock_same_tx(self):
        self.lock_manager.lock(1, "resource1")
        result = self.lock_manager.lock(1, "resource1")
        self.assertTrue(result)

    def test_unlock_held_lock(self):
        self.lock_manager.lock(1, "resource1")
        result = self.lock_manager.unlock(1, "resource1")
        self.assertTrue(result)
        self.assertIsNone(self.lock_manager.get_holder("resource1"))

    def test_unlock_not_held_lock(self):
        result = self.lock_manager.unlock(1, "resource1")
        self.assertFalse(result)

    def test_unlock_held_by_another_tx(self):
        self.lock_manager.lock(1, "resource1")
        result = self.lock_manager.unlock(2, "resource1")
        self.assertFalse(result)

    def test_get_locks_by_tx(self):
        self.lock_manager.lock(1, "resource1")
        self.lock_manager.lock(1, "resource2")

        locks = self.lock_manager.get_locks_by_tx(1)
        self.assertEqual(len(locks), 2)
        self.assertIn("resource1", locks)
        self.assertIn("resource2", locks)

    def test_get_locks_by_empty_tx(self):
        locks = self.lock_manager.get_locks_by_tx(999)
        self.assertEqual(len(locks), 0)

    def test_get_wait_queue_empty(self):
        queue = self.lock_manager.get_wait_queue("nonexistent")
        self.assertEqual(len(queue), 0)


class TestLockManagerConcurrency(unittest.TestCase):
    def setUp(self):
        self.lock_manager = LockManager()

    def tearDown(self):
        self.lock_manager.shutdown()

    def test_concurrent_lock_access(self):
        num_threads = 3
        iterations = 20
        resource = "shared_resource"
        errors = []
        order_record = []
        done_event = threading.Event()

        def worker(tx_id):
            try:
                for _ in range(iterations):
                    if done_event.is_set():
                        break
                    self.lock_manager.lock(tx_id, resource)
                    order_record.append(tx_id)
                    time.sleep(0.001)
                    self.lock_manager.unlock(tx_id, resource)
            except Exception as e:
                errors.append((tx_id, e))

        threads = []
        for i in range(num_threads):
            t = threading.Thread(target=worker, args=(i + 1,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=10.0)

        done_event.set()

        self.assertEqual(len(errors), 0)

    def test_lock_waiting(self):
        resource = "test_resource"
        release_event = threading.Event()
        acquired_by_tx2 = threading.Event()
        errors = []

        def tx1_worker():
            try:
                self.lock_manager.lock(1, resource)
                release_event.wait(timeout=2.0)
                self.lock_manager.unlock(1, resource)
            except Exception as e:
                errors.append(e)

        def tx2_worker():
            try:
                self.lock_manager.lock(2, resource)
                acquired_by_tx2.set()
                self.lock_manager.unlock(2, resource)
            except Exception as e:
                errors.append(e)

        t1 = threading.Thread(target=tx1_worker, daemon=True)
        t2 = threading.Thread(target=tx2_worker, daemon=True)

        t1.start()
        time.sleep(0.1)
        t2.start()

        time.sleep(0.2)
        self.assertFalse(acquired_by_tx2.is_set())

        release_event.set()

        t2.join(timeout=3.0)
        t1.join(timeout=3.0)

        self.assertTrue(acquired_by_tx2.is_set())
        self.assertEqual(len(errors), 0)


class TestDeadlockDetectionIntegration(unittest.TestCase):
    def test_deadlock_detection_with_lock_manager(self):
        detector = DeadlockDetector(scan_interval=0.1)
        lock_manager = LockManager(deadlock_detector=detector)

        resource_a = "A"
        resource_b = "B"

        tx1_locked_a = threading.Event()
        tx2_locked_b = threading.Event()
        tx1_done = threading.Event()
        tx2_done = threading.Event()

        tx1_error = []
        tx2_error = []

        def tx1_worker():
            try:
                lock_manager.lock(1, resource_a)
                tx1_locked_a.set()
                tx2_locked_b.wait(timeout=2.0)
                lock_manager.lock(1, resource_b)
                lock_manager.unlock(1, resource_b)
                lock_manager.unlock(1, resource_a)
            except DeadlockError as e:
                tx1_error.append(e)
            except Exception as e:
                tx1_error.append(e)
            finally:
                tx1_done.set()

        def tx2_worker():
            try:
                lock_manager.lock(2, resource_b)
                tx2_locked_b.set()
                tx1_locked_a.wait(timeout=2.0)
                lock_manager.lock(2, resource_a)
                lock_manager.unlock(2, resource_a)
                lock_manager.unlock(2, resource_b)
            except DeadlockError as e:
                tx2_error.append(e)
            except Exception as e:
                tx2_error.append(e)
            finally:
                tx2_done.set()

        t1 = threading.Thread(target=tx1_worker, daemon=True)
        t2 = threading.Thread(target=tx2_worker, daemon=True)

        t1.start()
        t2.start()

        tx1_locked_a.wait(timeout=2.0)
        tx2_locked_b.wait(timeout=2.0)

        tx1_done.wait(timeout=5.0)
        tx2_done.wait(timeout=5.0)

        t1.join(timeout=2.0)
        t2.join(timeout=2.0)

        lock_manager.shutdown()

        total_errors = len(tx1_error) + len(tx2_error)
        self.assertEqual(total_errors, 1)

        if tx1_error:
            self.assertIsInstance(tx1_error[0], DeadlockError)
            self.assertEqual(tx1_error[0].tx_id, 1)
        if tx2_error:
            self.assertIsInstance(tx2_error[0], DeadlockError)
            self.assertEqual(tx2_error[0].tx_id, 1)


class TestLockManagerContextManager(unittest.TestCase):
    def test_context_manager(self):
        with LockManager() as lm:
            self.assertTrue(lm.lock(1, "test"))
            self.assertTrue(lm.unlock(1, "test"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
