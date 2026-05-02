import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from deadlock_detector import DeadlockDetector


print("=" * 60)
print("测试 DeadlockDetector.remove_transaction 修复")
print("=" * 60)

detector = DeadlockDetector()

print("\n1. 建立循环 1 <-> 2")
detector.add_wait_edge(1, 2)
detector.add_wait_edge(2, 1)

graph = detector.get_wait_for_graph()
print(f"   等待图: {graph}")
assert 1 in graph, "事务 1 应该在图中"
assert 2 in graph, "事务 2 应该在图中"
assert 2 in graph[1], "1 应该等待 2"
assert 1 in graph[2], "2 应该等待 1"
print("   循环建立成功")

print("\n2. 调用 remove_transaction(1)")
detector.remove_transaction(1)

graph = detector.get_wait_for_graph()
print(f"   等待图: {graph}")

print("\n3. 验证结果")
if 1 not in graph and 2 not in graph:
    print("   通过: 事务 1 和 2 都已从图中移除")
    print("   (事务 2 被移除是因为它的邻居集合变为空)")
else:
    print(f"   失败: 图中仍有事务: {list(graph.keys())}")
    sys.exit(1)

print("\n" + "=" * 60)
print("修复验证成功!")
print("=" * 60)
