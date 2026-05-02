import threading
import time
import random
from typing import List, Set
from lock_manager import LockManager
from exceptions import DeadlockError


NUM_THREADS = 10
NUM_RESOURCES = 5
RUN_DURATION = 30.0
MAX_LOCKS_PER_TX = 3


class DemoWorker(threading.Thread):
    def __init__(self, tx_id: int, lock_manager: LockManager, stop_event: threading.Event):
        super().__init__(name=f"Tx-{tx_id}", daemon=True)
        self.tx_id = tx_id
        self.lock_manager = lock_manager
        self.stop_event = stop_event
        self.locks_held: Set[object] = set()
        self.lock_count = 0
        self.unlock_count = 0
        self.deadlock_count = 0

    def run(self):
        resources = [f"resource_{i}" for i in range(NUM_RESOURCES)]

        while not self.stop_event.is_set():
            try:
                action = random.choice(["lock", "unlock"]) if self.locks_held else "lock"

                if action == "lock" and len(self.locks_held) < MAX_LOCKS_PER_TX:
                    available_resources = [r for r in resources if r not in self.locks_held]
                    if available_resources:
                        resource = random.choice(available_resources)
                        if self.lock_manager.lock(self.tx_id, resource):
                            self.locks_held.add(resource)
                            self.lock_count += 1
                            time.sleep(random.uniform(0.01, 0.1))

                elif action == "unlock" and self.locks_held:
                    resource = random.choice(list(self.locks_held))
                    if self.lock_manager.unlock(self.tx_id, resource):
                        self.locks_held.discard(resource)
                        self.unlock_count += 1
                        time.sleep(random.uniform(0.01, 0.1))

                time.sleep(random.uniform(0.001, 0.01))

            except DeadlockError as e:
                self.deadlock_count += 1
                print(f"[{self.name}] {e} - Rolling back")
                for resource in list(self.locks_held):
                    try:
                        self.lock_manager.unlock(self.tx_id, resource)
                    except Exception:
                        pass
                self.locks_held.clear()
                time.sleep(random.uniform(0.1, 0.5))


def main():
    print("=" * 60)
    print("Lock Manager Demo with Deadlock Detection")
    print("=" * 60)
    print(f"Configuration:")
    print(f"  - Number of threads (transactions): {NUM_THREADS}")
    print(f"  - Number of resources: {NUM_RESOURCES}")
    print(f"  - Run duration: {RUN_DURATION} seconds")
    print(f"  - Max locks per transaction: {MAX_LOCKS_PER_TX}")
    print(f"  - Deadlock scan interval: 5 seconds")
    print("=" * 60)
    print()

    lock_manager = LockManager()
    stop_event = threading.Event()
    workers: List[DemoWorker] = []

    print("Starting worker threads...")
    for tx_id in range(1, NUM_THREADS + 1):
        worker = DemoWorker(tx_id, lock_manager, stop_event)
        workers.append(worker)
        worker.start()

    print(f"Running for {RUN_DURATION} seconds...\n")

    start_time = time.time()
    next_status_time = start_time + 5.0

    while time.time() - start_time < RUN_DURATION:
        time.sleep(0.1)
        current_time = time.time()
        if current_time >= next_status_time:
            elapsed = current_time - start_time
            remaining = RUN_DURATION - elapsed
            total_locks = sum(w.lock_count for w in workers)
            total_unlocks = sum(w.unlock_count for w in workers)
            total_deadlocks = sum(w.deadlock_count for w in workers)
            print(f"[Status] Elapsed: {elapsed:.1f}s, Remaining: {remaining:.1f}s")
            print(f"         Locks: {total_locks}, Unlocks: {total_unlocks}, Deadlocks resolved: {total_deadlocks}")
            print()
            next_status_time = current_time + 5.0

    print("\n" + "=" * 60)
    print("Stopping all worker threads...")
    stop_event.set()

    for worker in workers:
        worker.join(timeout=1.0)

    total_locks = sum(w.lock_count for w in workers)
    total_unlocks = sum(w.unlock_count for w in workers)
    total_deadlocks = sum(w.deadlock_count for w in workers)

    print("\n" + "=" * 60)
    print("Demo Results:")
    print("=" * 60)
    print(f"Total lock operations: {total_locks}")
    print(f"Total unlock operations: {total_unlocks}")
    print(f"Total deadlocks resolved: {total_deadlocks}")
    print("\nPer-thread statistics:")
    for worker in workers:
        print(f"  Tx-{worker.tx_id}: Locks={worker.lock_count}, Unlocks={worker.unlock_count}, Deadlocks={worker.deadlock_count}")
    print("=" * 60)

    lock_manager.shutdown()


if __name__ == "__main__":
    main()
