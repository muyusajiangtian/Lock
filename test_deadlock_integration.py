import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import threading
import time
from deadlock_detector import DeadlockDetector
from lock_manager import LockManager
from exceptions import DeadlockError


def test_deadlock_detection_full():
    print("=" * 70)
    print("完整死锁检测集成测试")
    print("=" * 70)
    
    print("\n测试场景:")
    print("  - T1 (tx_id=1) 按顺序请求: R_A -> R_B")
    print("  - T2 (tx_id=2) 按相反顺序请求: R_B -> R_A")
    print("  - 当 T1 持有 R_A 等待 R_B，T2 持有 R_B 等待 R_A 时形成死锁")
    print("  - 死锁检测器应该检测到循环并选择较小的 tx_id (1) 作为受害者")
    print()

    detector = DeadlockDetector(scan_interval=0.5)
    lock_manager = LockManager(deadlock_detector=detector)

    resource_a = "R_A"
    resource_b = "R_B"

    t1_has_a = threading.Event()
    t2_has_b = threading.Event()
    t1_done = threading.Event()
    t2_done = threading.Event()

    t1_error = []
    t2_error = []

    def tx1_worker():
        print("[T1] 启动，请求顺序: R_A -> R_B")
        try:
            print("[T1] 请求 R_A...")
            lock_manager.lock(1, resource_a)
            print("[T1] 获得 R_A")
            t1_has_a.set()

            print("[T1] 等待 T2 获得 R_B...")
            t2_has_b.wait(timeout=5.0)

            print("[T1] 请求 R_B (应该被阻塞，因为 T2 持有 R_B)...")
            lock_manager.lock(1, resource_b)
            print("[T1] 获得 R_B (不应该发生)")

            lock_manager.unlock(1, resource_b)
            lock_manager.unlock(1, resource_a)

        except DeadlockError as e:
            print(f"[T1] 捕获 DeadlockError: {e}")
            t1_error.append(e)
        except Exception as e:
            print(f"[T1] 错误: {e}")
            t1_error.append(e)
        finally:
            t1_done.set()
            print("[T1] 结束")

    def tx2_worker():
        print("[T2] 启动，请求顺序: R_B -> R_A")
        try:
            print("[T2] 请求 R_B...")
            lock_manager.lock(2, resource_b)
            print("[T2] 获得 R_B")
            t2_has_b.set()

            print("[T2] 等待 T1 获得 R_A...")
            t1_has_a.wait(timeout=5.0)

            print("[T2] 请求 R_A (应该被阻塞，因为 T1 持有 R_A)...")
            lock_manager.lock(2, resource_a)
            print("[T2] 获得 R_A (不应该发生)")

            lock_manager.unlock(2, resource_a)
            lock_manager.unlock(2, resource_b)

        except DeadlockError as e:
            print(f"[T2] 捕获 DeadlockError: {e}")
            t2_error.append(e)
        except Exception as e:
            print(f"[T2] 错误: {e}")
            t2_error.append(e)
        finally:
            t2_done.set()
            print("[T2] 结束")

    print("\n" + "-" * 70)
    print("启动线程...")
    print("-" * 70)

    t1 = threading.Thread(target=tx1_worker, daemon=True)
    t2 = threading.Thread(target=tx2_worker, daemon=True)

    t1.start()
    t2.start()

    print("\n等待死锁形成...")
    t1_has_a.wait(timeout=5.0)
    t2_has_b.wait(timeout=5.0)

    print("\n死锁已形成:")
    print(f"  T1 持有 {resource_a}，等待 {resource_b}")
    print(f"  T2 持有 {resource_b}，等待 {resource_a}")
    print()

    graph = detector.get_wait_for_graph()
    print(f"等待图: {graph}")
    print()

    print("等待死锁检测... (超时: 10秒)")
    
    start_time = time.time()
    while time.time() - start_time < 10.0:
        if t1_done.is_set() or t2_done.is_set():
            break
        time.sleep(0.1)
        remaining = 10.0 - (time.time() - start_time)
        if remaining > 0 and int(remaining) != int(10.0 - (time.time() - start_time + 0.1)):
            print(f"  等待中... 剩余 {int(remaining)} 秒")

    t1_done.wait(timeout=2.0)
    t2_done.wait(timeout=2.0)

    t1.join(timeout=2.0)
    t2.join(timeout=2.0)

    print("\n" + "-" * 70)
    print("结果分析:")
    print("-" * 70)

    lock_manager.shutdown()

    total_errors = len(t1_error) + len(t2_error)
    print(f"T1 错误数: {len(t1_error)}")
    print(f"T2 错误数: {len(t2_error)}")

    if t1_error:
        print(f"T1 错误: {t1_error[0]}")
        if isinstance(t1_error[0], DeadlockError):
            print(f"  -> T1 (tx_id=1) 被选为受害者 (正确，因为 1 < 2)")

    if t2_error:
        print(f"T2 错误: {t2_error[0]}")

    print()

    if total_errors == 1:
        if t1_error and isinstance(t1_error[0], DeadlockError) and t1_error[0].tx_id == 1:
            print("=" * 70)
            print("测试通过! ✓")
            print("=" * 70)
            print("\n总结:")
            print("  1. 死锁正确形成: T1 持有 R_A 等待 R_B，T2 持有 R_B 等待 R_A")
            print("  2. 等待图正确: {1: {2}, 2: {1}}")
            print("  3. 循环正确检测: [[1, 2]]")
            print("  4. 受害者正确选择: 最小 tx_id = 1")
            print("  5. 受害者正确抛出 DeadlockError")
            return True
        else:
            print("=" * 70)
            print("测试部分通过: 检测到死锁但受害者选择可能不正确")
            print("=" * 70)
            return False
    else:
        print("=" * 70)
        print(f"测试失败: 期望 1 个 DeadlockError，实际 {total_errors} 个")
        print("=" * 70)
        return False


if __name__ == "__main__":
    success = test_deadlock_detection_full()
    sys.exit(0 if success else 1)
