import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import threading
import time
from deadlock_detector import DeadlockDetector
from lock_manager import LockManager
from exceptions import DeadlockError


def test_deadlock_detector():
    print("=" * 60)
    print("测试 1: DeadlockDetector 基础功能")
    print("=" * 60)
    
    detector = DeadlockDetector(scan_interval=0.3)
    
    print("\n1.1 测试循环检测")
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 1)
    
    with detector._lock:
        cycles = detector._detect_cycles_internal()
    print(f"   循环 {1}<->{2}: 检测到 {cycles}")
    assert cycles == [[1, 2]], f"期望 [[1, 2]], 实际 {cycles}"
    
    print("\n1.2 测试 remove_transaction 清理等待图")
    detector2 = DeadlockDetector()
    detector2.add_wait_edge(1, 2)
    detector2.add_wait_edge(2, 1)
    
    print(f"   清理前: {detector2.get_wait_for_graph()}")
    detector2.remove_transaction(1)
    graph = detector2.get_wait_for_graph()
    print(f"   清理后: {graph}")
    assert graph == {}, f"期望空图, 实际 {graph}"
    
    print("\n1.3 测试后台线程和回调")
    victim_received = []
    def callback(v):
        victim_received.append(v)
    
    detector3 = DeadlockDetector(scan_interval=0.3)
    detector3.add_wait_edge(5, 10)
    detector3.add_wait_edge(10, 5)
    detector3.start(deadlock_callback=callback)
    
    for i in range(20):
        time.sleep(0.1)
        if victim_received:
            break
    
    print(f"   受害者选择: {victim_received}")
    assert victim_received == [5], f"期望 [5], 实际 {victim_received}"
    
    graph3 = detector3.get_wait_for_graph()
    print(f"   检测后等待图: {graph3}")
    assert graph3 == {}, f"期望空图, 实际 {graph3}"
    
    detector3.stop()
    
    print("\n   [PASS] DeadlockDetector 测试通过!")


def test_lock_manager_basic():
    print("\n" + "=" * 60)
    print("测试 2: LockManager 基础功能")
    print("=" * 60)
    
    lm = LockManager()
    
    print("\n2.1 测试基本 lock/unlock")
    assert lm.lock(1, "R1") == True
    assert lm.get_holder("R1") == 1
    assert lm.unlock(1, "R1") == True
    assert lm.get_holder("R1") is None
    
    print("\n2.2 测试重入锁")
    assert lm.lock(1, "R2") == True
    assert lm.lock(1, "R2") == True
    assert lm.unlock(1, "R2") == True
    assert lm.get_holder("R2") is None
    
    print("\n2.3 测试错误的 unlock")
    assert lm.unlock(99, "R99") == False
    
    lm.shutdown()
    print("\n   [PASS] LockManager 基础测试通过!")


def test_deadlock_integration():
    print("\n" + "=" * 60)
    print("测试 3: 完整死锁检测集成测试")
    print("=" * 60)
    
    detector = DeadlockDetector(scan_interval=0.3)
    lm = LockManager(deadlock_detector=detector)
    
    print("\n测试场景:")
    print("  T1 (tx_id=1) 请求顺序: R_A -> R_B")
    print("  T2 (tx_id=2) 请求顺序: R_B -> R_A")
    print("  期望: T1 被选为受害者 (较小的 tx_id)")
    
    t1_has_a = threading.Event()
    t2_has_b = threading.Event()
    t1_done = threading.Event()
    t2_done = threading.Event()
    
    t1_error = []
    t2_error = []
    
    def tx1_worker():
        try:
            lm.lock(1, "R_A")
            t1_has_a.set()
            t2_has_b.wait(timeout=5.0)
            lm.lock(1, "R_B")
            lm.unlock(1, "R_B")
            lm.unlock(1, "R_A")
        except DeadlockError as e:
            t1_error.append(e)
        except Exception as e:
            t1_error.append(e)
        finally:
            t1_done.set()
    
    def tx2_worker():
        try:
            lm.lock(2, "R_B")
            t2_has_b.set()
            t1_has_a.wait(timeout=5.0)
            lm.lock(2, "R_A")
            lm.unlock(2, "R_A")
            lm.unlock(2, "R_B")
        except DeadlockError as e:
            t2_error.append(e)
        except Exception as e:
            t2_error.append(e)
        finally:
            t2_done.set()
    
    print("\n启动线程...")
    t1 = threading.Thread(target=tx1_worker, daemon=True)
    t2 = threading.Thread(target=tx2_worker, daemon=True)
    t1.start()
    t2.start()
    
    print("等待死锁形成...")
    t1_has_a.wait(timeout=5.0)
    t2_has_b.wait(timeout=5.0)
    
    print("\n死锁已形成!")
    print(f"  等待图: {detector.get_wait_for_graph()}")
    
    print("\n等待死锁检测... (超时: 10秒)")
    for i in range(100):
        time.sleep(0.1)
        if t1_done.is_set() or t2_done.is_set():
            break
    
    t1_done.wait(timeout=2.0)
    t2_done.wait(timeout=2.0)
    
    t1.join(timeout=2.0)
    t2.join(timeout=2.0)
    
    lm.shutdown()
    
    print(f"\n结果:")
    print(f"  T1 错误数: {len(t1_error)}")
    print(f"  T2 错误数: {len(t2_error)}")
    
    if t1_error:
        print(f"  T1 错误: {t1_error[0]}")
        if isinstance(t1_error[0], DeadlockError):
            print(f"  -> T1 (tx_id=1) 被选为受害者 (正确!)")
    
    total_errors = len(t1_error) + len(t2_error)
    assert total_errors == 1, f"期望 1 个 DeadlockError, 实际 {total_errors}"
    assert len(t1_error) == 1, f"期望 T1 是受害者"
    assert isinstance(t1_error[0], DeadlockError), f"期望 DeadlockError"
    assert t1_error[0].tx_id == 1, f"期望受害者 tx_id=1"
    
    print("\n   [PASS] 完整死锁检测集成测试通过!")


def main():
    print("=" * 60)
    print("锁管理器修复验证")
    print("=" * 60)
    
    try:
        test_deadlock_detector()
        test_lock_manager_basic()
        test_deadlock_integration()
        
        print("\n" + "=" * 60)
        print("所有测试通过! [PASS]")
        print("=" * 60)
        return True
    except AssertionError as e:
        print(f"\n测试失败: {e}")
        import traceback
        traceback.print_exc()
        return False
    except Exception as e:
        print(f"\n错误: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
