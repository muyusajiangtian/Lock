import threading
import time
import random
from typing import List, Set
from lock_manager import LockManager
from exceptions import DeadlockError


NUM_THREADS = 20
NUM_RESOURCES = 10
RUN_DURATION = 30.0
MIN_LOCKS_PER_BATCH = 2
MAX_LOCKS_PER_BATCH = 4
MIN_HOLD_TIME = 0.01
MAX_HOLD_TIME = 0.05


class DemoWorker(threading.Thread):
    def __init__(self, tx_id: int, lock_manager: LockManager, stop_event: threading.Event):
        super().__init__(name=f"Tx-{tx_id}", daemon=True)
        self.tx_id = tx_id
        self.lock_manager = lock_manager
        self.stop_event = stop_event
        self.lock_count = 0
        self.unlock_count = 0
        self.deadlock_count = 0

    def run(self):
        resources = [f"resource_{i}" for i in range(NUM_RESOURCES)]

        while not self.stop_event.is_set():
            num_locks = random.randint(MIN_LOCKS_PER_BATCH, MAX_LOCKS_PER_BATCH)
            selected_resources = random.sample(resources, min(num_locks, len(resources)))
            
            if random.random() > 0.5:
                selected_resources = sorted(selected_resources)
            else:
                selected_resources = sorted(selected_resources, reverse=True)

            acquired: List[str] = []
            try:
                for resource in selected_resources:
                    if self.stop_event.is_set():
                        break
                    if self.lock_manager.lock(self.tx_id, resource):
                        acquired.append(resource)
                        self.lock_count += 1

                if len(acquired) == len(selected_resources) and not self.stop_event.is_set():
                    hold_time = random.uniform(MIN_HOLD_TIME, MAX_HOLD_TIME)
                    time.sleep(hold_time)

            except DeadlockError as e:
                self.deadlock_count += 1
                print(f"[{self.name}] {e} - Rolling back {len(acquired)} locks")
            finally:
                for resource in reversed(acquired):
                    try:
                        if self.lock_manager.unlock(self.tx_id, resource):
                            self.unlock_count += 1
                    except DeadlockError:
                        pass
                    except Exception:
                        pass

            if not self.stop_event.is_set():
                time.sleep(random.uniform(0.001, 0.005))


def main():
    print("=" * 60)
    print("Lock Manager Demo with Deadlock Detection")
    print("=" * 60)
    print(f"Configuration:")
    print(f"  - Number of threads (transactions): {NUM_THREADS}")
    print(f"  - Number of resources: {NUM_RESOURCES}")
    print(f"  - Run duration: {RUN_DURATION} seconds")
    print(f"  - Locks per batch: {MIN_LOCKS_PER_BATCH}-{MAX_LOCKS_PER_BATCH}")
    print(f"  - Hold time: {MIN_HOLD_TIME}-{MAX_HOLD_TIME} seconds")
    print(f"  - Deadlock scan interval: 5 seconds")
    print("=" * 60)
    print()
    print("Strategy: Transactions request multiple locks in random order.")
    print("          Deadlocks are likely when T1 waits for T2 while T2 waits for T1.")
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
    next_status_time = start_time + 3.0
    last_deadlock_count = 0

    while time.time() - start_time < RUN_DURATION:
        time.sleep(0.1)
        current_time = time.time()
        if current_time >= next_status_time:
            elapsed = current_time - start_time
            remaining = RUN_DURATION - elapsed
            total_locks = sum(w.lock_count for w in workers)
            total_unlocks = sum(w.unlock_count for w in workers)
            total_deadlocks = sum(w.deadlock_count for w in workers)
            new_deadlocks = total_deadlocks - last_deadlock_count
            last_deadlock_count = total_deadlocks
            
            print(f"[Status] Elapsed: {elapsed:.1f}s, Remaining: {remaining:.1f}s")
            print(f"         Locks: {total_locks}, Unlocks: {total_unlocks}")
            if new_deadlocks > 0:
                print(f"         Deadlocks resolved: {total_deadlocks} (+{new_deadlocks} new)")
            else:
                print(f"         Deadlocks resolved: {total_deadlocks}")
            print()
            next_status_time = current_time + 3.0

    print("\n" + "=" * 60)
    print("Stopping all worker threads...")
    stop_event.set()

    for worker in workers:
        worker.join(timeout=2.0)

    total_locks = sum(w.lock_count for w in workers)
    total_unlocks = sum(w.unlock_count for w in workers)
    total_deadlocks = sum(w.deadlock_count for w in workers)

    print("\n" + "=" * 60)
    print("Demo Results:")
    print("=" * 60)
    print(f"Total lock operations: {total_locks}")
    print(f"Total unlock operations: {total_unlocks}")
    print(f"Total deadlocks resolved: {total_deadlocks}")
    
    if total_deadlocks > 0:
        print("\n  ✓ Deadlock detection is working correctly!")
    else:
        print("\n  ⚠ No deadlocks detected. Try running again or increase concurrency.")
    
    print("\nPer-thread statistics:")
    for worker in workers:
        if worker.deadlock_count > 0:
            print(f"  Tx-{worker.tx_id}: Locks={worker.lock_count}, Unlocks={worker.unlock_count}, Deadlocks={worker.deadlock_count}  <- Victim")
        else:
            print(f"  Tx-{worker.tx_id}: Locks={worker.lock_count}, Unlocks={worker.unlock_count}, Deadlocks={worker.deadlock_count}")
    print("=" * 60)

    lock_manager.shutdown()


if __name__ == "__main__":
    main()
