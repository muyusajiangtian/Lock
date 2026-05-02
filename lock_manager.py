import threading
from typing import Dict, Deque, Optional, Set
from collections import deque
from exceptions import DeadlockError
from deadlock_detector import DeadlockDetector


class LockManager:
    def __init__(self, deadlock_detector: Optional[DeadlockDetector] = None):
        self._lock_holders: Dict[object, int] = {}
        self._wait_queues: Dict[object, Deque[int]] = {}
        self._tx_locks: Dict[int, Set[object]] = {}
        self._cv_map: Dict[object, threading.Condition] = {}
        self._global_lock = threading.RLock()
        self._deadlock_victims: Set[int] = set()
        self._deadlock_detector = deadlock_detector or DeadlockDetector()
        self._deadlock_detector.start(deadlock_callback=self._on_deadlock_detected)

    def _on_deadlock_detected(self, victim_tx: int):
        with self._global_lock:
            self._deadlock_victims.add(victim_tx)
            for resource, holder in list(self._lock_holders.items()):
                if holder == victim_tx:
                    self._release_lock_internal(victim_tx, resource)
            for resource, cv in self._cv_map.items():
                with cv:
                    cv.notify_all()

    def _get_condition(self, resource: object) -> threading.Condition:
        if resource not in self._cv_map:
            self._cv_map[resource] = threading.Condition(self._global_lock)
        return self._cv_map[resource]

    def lock(self, tx_id: int, resource: object) -> bool:
        while True:
            with self._global_lock:
                if tx_id in self._deadlock_victims:
                    self._deadlock_victims.discard(tx_id)
                    raise DeadlockError(tx_id)

                current_holder = self._lock_holders.get(resource)

                if current_holder is None:
                    self._lock_holders[resource] = tx_id
                    if tx_id not in self._tx_locks:
                        self._tx_locks[tx_id] = set()
                    self._tx_locks[tx_id].add(resource)

                    if resource in self._wait_queues:
                        if tx_id in self._wait_queues[resource]:
                            self._wait_queues[resource].remove(tx_id)
                            if current_holder is not None:
                                self._deadlock_detector.remove_wait_edge(tx_id, current_holder)
                        if not self._wait_queues[resource]:
                            del self._wait_queues[resource]

                    return True

                if current_holder == tx_id:
                    return True

                if resource not in self._wait_queues:
                    self._wait_queues[resource] = deque()

                if tx_id not in self._wait_queues[resource]:
                    self._wait_queues[resource].append(tx_id)
                    self._deadlock_detector.add_wait_edge(tx_id, current_holder)

                cv = self._get_condition(resource)
                cv.wait()

    def unlock(self, tx_id: int, resource: object) -> bool:
        with self._global_lock:
            if tx_id in self._deadlock_victims:
                self._deadlock_victims.discard(tx_id)
                raise DeadlockError(tx_id)

            return self._release_lock_internal(tx_id, resource)

    def _release_lock_internal(self, tx_id: int, resource: object) -> bool:
        current_holder = self._lock_holders.get(resource)

        if current_holder != tx_id:
            return False

        del self._lock_holders[resource]
        if tx_id in self._tx_locks:
            self._tx_locks[tx_id].discard(resource)
            if not self._tx_locks[tx_id]:
                del self._tx_locks[tx_id]
                self._deadlock_detector.remove_transaction(tx_id)

        if resource in self._wait_queues and self._wait_queues[resource]:
            next_tx = self._wait_queues[resource][0]
            self._lock_holders[resource] = next_tx
            if next_tx not in self._tx_locks:
                self._tx_locks[next_tx] = set()
            self._tx_locks[next_tx].add(resource)

            self._wait_queues[resource].popleft()
            self._deadlock_detector.remove_wait_edge(next_tx, tx_id)

            new_holder = self._lock_holders.get(resource)
            if new_holder is not None:
                for waiter in list(self._wait_queues.get(resource, [])):
                    self._deadlock_detector.add_wait_edge(waiter, new_holder)

            if resource in self._cv_map:
                cv = self._cv_map[resource]
                cv.notify_all()

            if resource in self._wait_queues and not self._wait_queues[resource]:
                del self._wait_queues[resource]

        return True

    def get_holder(self, resource: object) -> Optional[int]:
        with self._global_lock:
            return self._lock_holders.get(resource)

    def get_locks_by_tx(self, tx_id: int) -> Set[object]:
        with self._global_lock:
            return self._tx_locks.get(tx_id, set()).copy()

    def get_wait_queue(self, resource: object) -> Deque[int]:
        with self._global_lock:
            return deque(self._wait_queues.get(resource, []))

    def shutdown(self):
        self._deadlock_detector.stop()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.shutdown()
        return False
