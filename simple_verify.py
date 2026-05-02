import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from deadlock_detector import DeadlockDetector


def test_remove_transaction():
    print("Test 1: remove_transaction 清理等待图")
    
    detector = DeadlockDetector()
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 1)
    
    graph = detector.get_wait_for_graph()
    print(f"  循环 1<->2 建立后: {graph}")
    assert 1 in graph and 2 in graph, "循环未建立"
    
    detector.remove_transaction(1)
    graph = detector.get_wait_for_graph()
    print(f"  删除事务 1 后: {graph}")
    
    assert 1 not in graph, f"事务 1 仍在图中"
    assert 2 not in graph, f"事务 2 仍在图中 (邻居为空应被清理)"
    
    print("  PASS")
    detector.stop()


def test_cycle_detection():
    print("\nTest 2: 循环检测自动清理")
    
    detector = DeadlockDetector(scan_interval=0.1)
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 1)
    
    graph = detector.get_wait_for_graph()
    print(f"  启动前: {graph}")
    
    detector.start()
    
    import time
    for i in range(10):
        time.sleep(0.1)
        graph = detector.get_wait_for_graph()
        print(f"  等待 {i+1}/10: {graph}")
        if 1 not in graph and 2 not in graph:
            break
    
    graph = detector.get_wait_for_graph()
    assert 1 not in graph, f"事务 1 仍在图中: {graph}"
    assert 2 not in graph, f"事务 2 仍在图中: {graph}"
    
    print("  PASS")
    detector.stop()


def test_three_node_cycle():
    print("\nTest 3: 三节点循环检测")
    
    detector = DeadlockDetector(scan_interval=0.1)
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 3)
    detector.add_wait_edge(3, 1)
    
    print(f"  循环 1->2->3->1 建立")
    
    victim = None
    def callback(v):
        nonlocal victim
        victim = v
        print(f"  受害者选择: {v}")
    
    detector.start(deadlock_callback=callback)
    
    import time
    for i in range(30):
        time.sleep(0.1)
        if victim is not None:
            break
    
    assert victim == 1, f"期望受害者 1 (最小), 实际 {victim}"
    
    graph = detector.get_wait_for_graph()
    print(f"  检测后图: {graph}")
    
    print("  PASS")
    detector.stop()


def main():
    print("=" * 60)
    print("验证 DeadlockDetector 修复")
    print("=" * 60)
    
    try:
        test_remove_transaction()
        test_cycle_detection()
        test_three_node_cycle()
        
        print("\n" + "=" * 60)
        print("所有 DeadlockDetector 测试通过!")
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
