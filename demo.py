import threading
import time
import random
from typing import List
from lock_manager import LockManager
from exceptions import DeadlockError


NUM_PAIRS = 8
RUN_DURATION = 30.0
HOLD_TIME = 0.03
DEADLOCK_SCAN_INTERVAL = 2.0


class DemoWorker(threading.Thread):
    def __init__(self, tx_id: int, lock_manager: LockManager, stop_event: threading.Event, 
                 resource_a: str, resource_b: str, is_forward: bool):
        super().__init__(name=f"Tx-{tx_id}", daemon=True)
        self.tx_id = tx_id
        self.lock_manager = lock_manager
        self.stop_event = stop_event
        self.resource_a = resource_a
        self.resource_b = resource_b
        self.is_forward = is_forward
        self.lock_count = 0
        self.unlock_count = 0
        self.deadlock_count = 0
        self.direction = "forward" if is_forward else "reverse"

    def run(self):
        if self.is_forward:
            first_resource = self.resource_a
            second_resource = self.resource_b
        else:
            first_resource = self.resource_b
            second_resource = self.resource_a

        while not self.stop_event.is_set():
            acquired: List[str] = []
            try:
                if self.stop_event.is_set():
                    break

                if self.lock_manager.lock(self.tx_id, first_resource):
                    acquired.append(first_resource)
                    self.lock_count += 1

                if self.stop_event.is_set():
                    break

                time.sleep(HOLD_TIME)

                if self.lock_manager.lock(self.tx_id, second_resource):
                    acquired.append(second_resource)
                    self.lock_count += 1

                time.sleep(HOLD_TIME)

            except DeadlockError as e:
                self.deadlock_count += 1
                print(f"[{self.name} ({self.direction})] {e} - Rolling back {len(acquired)} locks")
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
    print("=" * 70)
    print("Lock Manager Demo with Deadlock Detection")
    print("=" * 70)
    print(f"Configuration:")
    print(f"  - Number of resource pairs: {NUM_PAIRS}")
    print(f"  - Total threads: {NUM_PAIRS * 2} (2 per resource pair)")
    print(f"  - Run duration: {RUN_DURATION} seconds")
    print(f"  - Hold time between lock requests: {HOLD_TIME} seconds")
    print(f"  - Deadlock scan interval: {DEADLOCK_SCAN_INTERVAL} seconds")
    print("=" * 70)
    print()
    print("Deadlock Trigger Strategy:")
    print("  - For each resource pair (R_a, R_b):")
    print("    - T_forward requests: R_a -> R_b (forward order)")
    print("    - T_reverse requests: R_b -> R_a (reverse order)")
    print("  - When T_forward holds R_a waiting for R_b,")
    print("    and T_reverse holds R_b waiting for R_a, DEADLOCK!")
    print()

    from deadlock_detector import DeadlockDetector
    detector = DeadlockDetector(scan_interval=DEADLOCK_SCAN_INTERVAL)
    lock_manager = LockManager(deadlock_detector=detector)
    
    stop_event = threading.Event()
    workers: List[DemoWorker] = []

    print("Starting worker threads...")
    tx_id = 1
    for pair_id in range(NUM_PAIRS):
        resource_a = f"R_{pair_id}_A"
        resource_b = f"R_{pair_id}_B"
        
        forward_worker = DemoWorker(tx_id, lock_manager, stop_event, resource_a, resource_b, True)
        workers.append(forward_worker)
        tx_id += 1
        
        reverse_worker = DemoWorker(tx_id, lock_manager, stop_event, resource_a, resource_b, False)
        workers.append(reverse_worker)
        tx_id += 1

    for worker in workers:
        worker.start()

    print(f"Running for {RUN_DURATION} seconds...\n")

    start_time = time.time()
    next_status_time = start_time + 2.0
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
            next_status_time = current_time + 2.0

    print("\n" + "=" * 70)
    print("Stopping all worker threads...")
    stop_event.set()

    for worker in workers:
        worker.join(timeout=3.0)

    total_locks = sum(w.lock_count for w in workers)
    total_unlocks = sum(w.unlock_count for w in workers)
    total_deadlocks = sum(w.deadlock_count for w in workers)

    print("\n" + "=" * 70)
    print("Demo Results:")
    print("=" * 70)
    print(f"Total lock operations: {total_locks}")
    print(f"Total unlock operations: {total_unlocks}")
    print(f"Total deadlocks resolved: {total_deadlocks}")
    
    if total_deadlocks > 0:
        print("\n  ===============================================")
        print("  ✓ SUCCESS: Deadlock detection is working!")
        print(f"    Total deadlocks detected and resolved: {total_deadlocks}")
        print("  ===============================================")
    else:
        print("\n  ===============================================")
        print("  ⚠ No deadlocks detected.")
        print("    Try increasing NUM_PAIRS or HOLD_TIME.")
        print("  ===============================================")
    
    print("\nPer-thread statistics (only threads with deadlocks shown):")
    for worker in workers:
        if worker.deadlock_count > 0:
            print(f"  {worker.name} ({worker.direction}): "
                  f"Locks={worker.lock_count}, Unlocks={worker.unlock_count}, "
                  f"Deadlocks={worker.deadlock_count}  <- VICTIM")
    
    print("\n" + "=" * 70)

    lock_manager.shutdown()


if __name__ == "__main__":
    main()
