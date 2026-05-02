import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import threading
import time
from deadlock_detector import DeadlockDetector
from lock_manager import LockManager
from exceptions import DeadlockError


print("=" * 70)
print("简单死锁测试 (带超时保护)")
print("=" * 70)

detector = DeadlockDetector(scan_interval=0.5)
lm = LockManager(deadlock_detector=detector)

print("\n场景:")
print("  T1 (tx_id=1) 请求 R_A, 然后 R_B")
print("  T2 (tx_id=2) 请求 R_B, 然后 R_A")
print()

t1_result = []
t2_result = []

def tx1():
    print("[T1] 启动")
    try:
        print("[T1] 请求 R_A...")
        lm.lock(1, "R_A")
        print("[T1] 获得 R_A")
        
        print("[T1] 等待 T2 获得 R_B...")
        timeout = time.time() + 5.0
        while lm.get_holder("R_B") != 2 and time.time() < timeout:
            time.sleep(0.1)
        
        if lm.get_holder("R_B") != 2:
            print("[T1] 警告: T2 未获得 R_B")
        else:
            print("[T1] T2 已获得 R_B")
        
        print("[T1] 请求 R_B (应该等待 T2)...")
        lm.lock(1, "R_B")
        print("[T1] 获得 R_B (不应该发生)")
        
        lm.unlock(1, "R_B")
        lm.unlock(1, "R_A")
        t1_result.append("completed")
        
    except DeadlockError as e:
        print(f"[T1] 捕获 DeadlockError: {e}")
        t1_result.append(("deadlock", e.tx_id))
    except Exception as e:
        print(f"[T1] 错误: {e}")
        t1_result.append(("error", str(e)))


def tx2():
    print("[T2] 启动")
    try:
        print("[T2] 请求 R_B...")
        lm.lock(2, "R_B")
        print("[T2] 获得 R_B")
        
        print("[T2] 等待 T1 获得 R_A...")
        timeout = time.time() + 5.0
        while lm.get_holder("R_A") != 1 and time.time() < timeout:
            time.sleep(0.1)
        
        if lm.get_holder("R_A") != 1:
            print("[T2] 警告: T1 未获得 R_A")
        else:
            print("[T2] T1 已获得 R_A")
        
        print("[T2] 请求 R_A (应该等待 T1)...")
        lm.lock(2, "R_A")
        print("[T2] 获得 R_A (不应该发生)")
        
        lm.unlock(2, "R_A")
        lm.unlock(2, "R_B")
        t2_result.append("completed")
        
    except DeadlockError as e:
        print(f"[T2] 捕获 DeadlockError: {e}")
        t2_result.append(("deadlock", e.tx_id))
    except Exception as e:
        print(f"[T2] 错误: {e}")
        t2_result.append(("error", str(e)))


print("\n启动线程...")
t1_thread = threading.Thread(target=tx1, daemon=True)
t2_thread = threading.Thread(target=tx2, daemon=True)

t1_thread.start()
t2_thread.start()

print("\n等待死锁检测 (最多 15 秒)...")
start_time = time.time()
while time.time() - start_time < 15.0:
    if t1_result or t2_result:
        break
    time.sleep(0.5)
    elapsed = time.time() - start_time
    graph = detector.get_wait_for_graph()
    print(f"  等待中... 已过 {elapsed:.1f}s, 等待图: {graph}")

print("\n等待线程结束 (最多 5 秒)...")
t1_thread.join(timeout=5.0)
t2_thread.join(timeout=5.0)

lm.shutdown()

print("\n" + "=" * 70)
print("结果:")
print("=" * 70)
print(f"T1 结果: {t1_result}")
print(f"T2 结果: {t2_result}")

total_deadlocks = 0
if t1_result and t1_result[0][0] == "deadlock":
    total_deadlocks += 1
    print(f"\nT1 被选为受害者 (tx_id={t1_result[0][1]})")
if t2_result and t2_result[0][0] == "deadlock":
    total_deadlocks += 1
    print(f"\nT2 被选为受害者 (tx_id={t2_result[0][1]})")

if total_deadlocks == 1:
    if t1_result and t1_result[0][0] == "deadlock" and t1_result[0][1] == 1:
        print("\n" + "=" * 70)
        print("测试通过!")
        print("  - 死锁正确检测")
        print("  - T1 (较小的 tx_id=1) 被选为受害者")
        print("=" * 70)
    else:
        print("\n部分通过: 检测到死锁但受害者选择可能不正确")
else:
    print(f"\n测试失败: 期望 1 个死锁, 实际 {total_deadlocks} 个")
