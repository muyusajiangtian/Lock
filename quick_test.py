import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from exceptions import DeadlockError
from deadlock_detector import DeadlockDetector
from lock_manager import LockManager

print("=== Quick Test Suite ===\n")

print("Test 1: DeadlockError exception")
try:
    error = DeadlockError(42)
    assert error.tx_id == 42
    assert "Transaction 42" in str(error)
    print("  PASS: DeadlockError works correctly")
except Exception as e:
    print(f"  FAIL: {e}")

print("\nTest 2: DeadlockDetector - add/remove edges")
try:
    detector = DeadlockDetector()
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 3)
    
    graph = detector.get_wait_for_graph()
    assert 1 in graph
    assert 2 in graph[1]
    assert 2 in graph
    assert 3 in graph[2]
    
    detector.remove_wait_edge(1, 2)
    graph = detector.get_wait_for_graph()
    assert 1 not in graph
    
    print("  PASS: Wait edges added/removed correctly")
except Exception as e:
    print(f"  FAIL: {e}")

print("\nTest 3: DeadlockDetector - remove transaction")
try:
    detector = DeadlockDetector()
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 3)
    detector.add_wait_edge(3, 1)
    
    detector.remove_transaction(2)
    graph = detector.get_wait_for_graph()
    assert 2 not in graph
    assert 2 not in graph.get(1, set())
    assert 2 not in graph.get(3, set())
    
    print("  PASS: Transaction removed from all edges")
except Exception as e:
    print(f"  FAIL: {e}")

print("\nTest 4: LockManager - basic lock/unlock")
try:
    lm = LockManager()
    
    assert lm.lock(1, "resource1") == True
    assert lm.get_holder("resource1") == 1
    assert "resource1" in lm.get_locks_by_tx(1)
    
    assert lm.unlock(1, "resource1") == True
    assert lm.get_holder("resource1") is None
    assert "resource1" not in lm.get_locks_by_tx(1)
    
    lm.shutdown()
    print("  PASS: Basic lock/unlock works correctly")
except Exception as e:
    print(f"  FAIL: {e}")

print("\nTest 5: LockManager - reentrant lock same transaction")
try:
    lm = LockManager()
    
    assert lm.lock(1, "resource1") == True
    assert lm.lock(1, "resource1") == True
    assert lm.get_holder("resource1") == 1
    
    assert lm.unlock(1, "resource1") == True
    assert lm.get_holder("resource1") is None
    
    lm.shutdown()
    print("  PASS: Reentrant lock works for same transaction")
except Exception as e:
    print(f"  FAIL: {e}")

print("\nTest 6: LockManager - unlock by wrong transaction")
try:
    lm = LockManager()
    
    lm.lock(1, "resource1")
    assert lm.unlock(2, "resource1") == False
    assert lm.get_holder("resource1") == 1
    
    lm.shutdown()
    print("  PASS: Cannot unlock held by another transaction")
except Exception as e:
    print(f"  FAIL: {e}")

print("\nTest 7: LockManager - unlock non-existent")
try:
    lm = LockManager()
    
    assert lm.unlock(1, "nonexistent") == False
    
    lm.shutdown()
    print("  PASS: Unlock non-existent returns False")
except Exception as e:
    print(f"  FAIL: {e}")

print("\nTest 8: LockManager - context manager")
try:
    with LockManager() as lm:
        assert lm.lock(1, "test") == True
        assert lm.unlock(1, "test") == True
    print("  PASS: Context manager works correctly")
except Exception as e:
    print(f"  FAIL: {e}")

print("\n=== All quick tests completed ===")
