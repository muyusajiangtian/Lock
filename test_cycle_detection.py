import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from deadlock_detector import DeadlockDetector


def test_cycle_detection_direct():
    print("=" * 60)
    print("直接测试 _detect_cycles 方法")
    print("=" * 60)
    
    detector = DeadlockDetector()
    
    print("\n1. 建立循环 1 <-> 2")
    detector.add_wait_edge(1, 2)
    detector.add_wait_edge(2, 1)
    
    graph = detector.get_wait_for_graph()
    print(f"   等待图: {graph}")
    
    print("\n2. 直接调用 _detect_cycles (不启动后台线程)")
    with detector._lock:
        cycles = detector._detect_cycles()
        print(f"   检测到的循环: {cycles}")
        
        if cycles:
            print("   通过: 循环被正确检测!")
        else:
            print("   失败: 未检测到循环!")
            sys.exit(1)
    
    print("\n3. 测试三节点循环 1->2->3->1")
    detector2 = DeadlockDetector()
    detector2.add_wait_edge(1, 2)
    detector2.add_wait_edge(2, 3)
    detector2.add_wait_edge(3, 1)
    
    graph2 = detector2.get_wait_for_graph()
    print(f"   等待图: {graph2}")
    
    with detector2._lock:
        cycles2 = detector2._detect_cycles()
        print(f"   检测到的循环: {cycles2}")
        
        if cycles2:
            print("   通过: 三节点循环被正确检测!")
        else:
            print("   失败: 未检测到三节点循环!")
            sys.exit(1)
    
    print("\n" + "=" * 60)
    print("循环检测算法测试通过!")
    print("=" * 60)


if __name__ == "__main__":
    test_cycle_detection_direct()
