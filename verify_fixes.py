import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import threading
import time
from exceptions import DeadlockError
from deadlock_detector import DeadlockDetector
from lock_manager import LockManager


def test_remove_transaction_cleans_graph():
    print("Test 1: remove_transaction 完全清理等待图")
    
    detector = DeadlockDetector()
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 1)
    
    graph = detector.get_wait_for_graph()
    print(f"  循环建立后: {graph}")
    assert 1 in graph
    assert 2 in graph
    assert 2 in graph[1]
    assert 1 in graph[2]
    
    detector.remove_transaction(1)
    graph = detector.get_wait_for_graph()
    print(f"  删除事务 1 后: {graph}")
    
    assert 1 not in graph, f"事务 1 仍在图中: {graph}"
    assert 2 not in graph, f"事务 2 仍在图中 (应该被清理因为邻居为空): {graph}"
    
    print("  PASS: 等待图被完全清理")
    detector.stop()


def test_simple_cycle_detection():
    print("\nTest 2: 简单循环检测 (test_simple_cycle_detection)")
    
    detector = DeadlockDetector(scan_interval=0.1)
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 1)
    
    graph = detector.get_wait_for_graph()
    print(f"  初始图: {graph}")
    
    detector.start()
    time.sleep(0.5)
    
    graph = detector.get_wait_for_graph()
    print(f"  检测后: {graph}")
    
    assert 1 not in graph, f"事务 1 仍在图中: {graph}"
    assert 2 not in graph, f"事务 2 仍在图中: {graph}"
    
    print("  PASS: 循环被正确检测和清理")
    detector.stop()


def test_three_node_cycle():
    print("\nTest 3: 三节点循环检测")
    
    detector = DeadlockDetector(scan_interval=0.1)
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 3)
    detector.add_wait_edge(3, 1)
    
    graph = detector.get_wait_for_graph()
    print(f"  初始图: {graph}")
    
    detector.start()
    time.sleep(0.5)
    
    graph = detector.get_wait_for_graph()
    print(f"  检测后: {graph}")
    
    assert 1 not in graph, f"事务 1 仍在图中: {graph}"
    
    print("  PASS: 三节点循环被正确检测")
    detector.stop()


def test_victim_selection():
    print("\nTest 4: 受害者选择 (最小 tx_id)")
    
    detected_victim = None
    
    def callback(victim):
        nonlocal detected_victim
        detected_victim = victim
        print(f"  回调: 受害者 = {victim}")
    
    detector = DeadlockDetector(scan_interval=0.1)
    detector.add_wait_edge(5, 10)
    detector.add_wait_edge(10, 5)
    
    detector.start(deadlock_callback=callback)
    time.sleep(0.5)
    
    assert detected_victim == 5, f"期望受害者 5, 实际 {detected_victim}"
    
    print("  PASS: 正确选择最小 tx_id 作为受害者")
    detector.stop()


def test_deadlock_detection_with_lock_manager():
    print("\nTest 5: 锁管理器死锁检测集成")
    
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
            print(f"  Tx-1: {e}")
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
            print(f"  Tx-2: {e}")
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
    
    print(f"  Tx-1 持有 A, Tx-2 持有 B - 死锁形成")
    
    tx1_done.wait(timeout=5.0)
    tx2_done.wait(timeout=5.0)
    
    t1.join(timeout=2.0)
    t2.join(timeout=2.0)
    
    lock_manager.shutdown()
    
    total_errors = len(tx1_error) + len(tx2_error)
    assert total_errors == 1, f"期望 1 个死锁错误, 实际 {total_errors}"
    
    if tx1_error:
        assert isinstance(tx1_error[0], DeadlockError)
        assert tx1_error[0].tx_id == 1, f"期望受害者 1, 实际 {tx1_error[0].tx_id}"
        print(f"  确认: Tx-1 (较小 tx_id) 被选为受害者")
    
    print("  PASS: 死锁检测集成测试通过")


def main():
    print("=" * 60)
    print("验证锁管理器修复")
    print("=" * 60)
    
    try:
        test_remove_transaction_cleans_graph()
        test_simple_cycle_detection()
        test_three_node_cycle()
        test_victim_selection()
        test_deadlock_detection_with_lock_manager()
        
        print("\n" + "=" * 60)
        print("所有测试通过! ✓")
        print("=" * 60)
        return True
    except AssertionError as e:
        print(f"\n测试失败: {e}")
        return False
    except Exception as e:
        print(f"\n错误: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
