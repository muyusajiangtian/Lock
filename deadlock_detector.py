import threading
import time
from typing import Dict, Set, Optional, List
from exceptions import DeadlockError


class DeadlockDetector:
    def __init__(self, scan_interval: float = 5.0):
        self._wait_for_graph: Dict[int, Set[int]] = {}
        self._lock = threading.Lock()
        self._scan_interval = scan_interval
        self._running = False
        self._scanner_thread: Optional[threading.Thread] = None
        self._deadlock_callback: Optional[callable] = None

    def start(self, deadlock_callback: callable = None):
        with self._lock:
            if self._running:
                return
            self._running = True
            self._deadlock_callback = deadlock_callback
            self._scanner_thread = threading.Thread(
                target=self._scanner_loop,
                daemon=True
            )
            self._scanner_thread.start()

    def stop(self):
        with self._lock:
            self._running = False
        if self._scanner_thread:
            self._scanner_thread.join(timeout=1.0)

    def add_wait_edge(self, waiter: int, holder: int):
        with self._lock:
            if waiter not in self._wait_for_graph:
                self._wait_for_graph[waiter] = set()
            self._wait_for_graph[waiter].add(holder)

    def remove_wait_edge(self, waiter: int, holder: int):
        with self._lock:
            if waiter in self._wait_for_graph:
                self._wait_for_graph[waiter].discard(holder)
                if not self._wait_for_graph[waiter]:
                    del self._wait_for_graph[waiter]

    def remove_transaction(self, tx_id: int):
        with self._lock:
            if tx_id in self._wait_for_graph:
                del self._wait_for_graph[tx_id]
            keys_to_remove = []
            for waiter, holders in self._wait_for_graph.items():
                holders.discard(tx_id)
                if not holders:
                    keys_to_remove.append(waiter)
            for key in keys_to_remove:
                del self._wait_for_graph[key]

    def _scanner_loop(self):
        while True:
            time.sleep(self._scan_interval)
            with self._lock:
                if not self._running:
                    break
                cycles = self._detect_cycles()
                if cycles:
                    self._resolve_deadlock(cycles)

    def _detect_cycles(self) -> List[List[int]]:
        visited: Set[int] = set()
        recursion_stack: Set[int] = set()
        cycles: List[List[int]] = []
        path: List[int] = []

        def dfs(node: int):
            if node in recursion_stack:
                idx = path.index(node)
                cycle = path[idx:]
                cycles.append(cycle)
                return
            if node in visited:
                return

            visited.add(node)
            recursion_stack.add(node)
            path.append(node)

            for neighbor in self._wait_for_graph.get(node, set()):
                dfs(neighbor)

            path.pop()
            recursion_stack.remove(node)

        all_nodes = set(self._wait_for_graph.keys())
        for waiters in self._wait_for_graph.values():
            all_nodes.update(waiters)

        for node in all_nodes:
            if node not in visited:
                dfs(node)

        return cycles

    def _resolve_deadlock(self, cycles: List[List[int]]):
        involved_txs = set()
        for cycle in cycles:
            involved_txs.update(cycle)

        victim = min(involved_txs)
        self.remove_transaction(victim)

        if self._deadlock_callback:
            try:
                self._deadlock_callback(victim)
            except Exception:
                pass

    def get_wait_for_graph(self) -> Dict[int, Set[int]]:
        with self._lock:
            return {k: v.copy() for k, v in self._wait_for_graph.items()}
