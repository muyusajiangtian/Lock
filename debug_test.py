import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import threading
import time
from deadlock_detector import DeadlockDetector


print("=" * 70)
print("调试测试: 仅测试 DeadlockDetector (不含 LockManager)")
print("=" * 70)

detector = DeadlockDetector(scan_interval=0.5)

print("\n1. 建立循环 1 <-> 2")
detector.add_wait_edge(1, 2)
detector.add_wait_edge(2, 1)

graph = detector.get_wait_for_graph()
print(f"   等待图: {graph}")

print("\n2. 直接调用 _detect_cycles_internal (不启动后台线程)")
with detector._lock:
    cycles = detector._detect_cycles_internal()
    print(f"   检测到的循环: {cycles}")

if cycles == [[1, 2]]:
    print("   通过: 循环检测正确!")
else:
    print(f"   失败: 期望 [[1, 2]], 实际 {cycles}")
    sys.exit(1)

print("\n3. 测试受害者回调")
victim_received = []

def callback(victim):
    print(f"   回调被调用: 受害者 = {victim}")
    victim_received.append(victim)

detector2 = DeadlockDetector(scan_interval=0.5)
detector2.add_wait_edge(1, 2)
detector2.add_wait_edge(2, 1)

print("   启动后台扫描线程...")
detector2.start(deadlock_callback=callback)

print("   等待最多 3 秒...")
for i in range(30):
    time.sleep(0.1)
    if victim_received:
        print(f"   检测到受害者: {victim_received[0]}")
        break

if victim_received:
    if victim_received[0] == 1:
        print("   通过: 正确选择最小 tx_id (1) 作为受害者!")
    else:
        print(f"   失败: 期望受害者 1, 实际 {victim_received[0]}")
else:
    print("   失败: 未检测到死锁 (回调未被调用)")

graph_after = detector2.get_wait_for_graph()
print(f"   检测后等待图: {graph_after}")

detector2.stop()

print("\n" + "=" * 70)
print("调试测试完成")
print("=" * 70)
