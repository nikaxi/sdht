import com.bbq.containers.SyncedMap
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{ExecutorService, Executors, TimeUnit}

class SyncedMapTest extends AnyFlatSpec with Matchers {
  
  // 测试用例1: 基本添加和获取功能
  "SyncedMap" should "add and retrieve values correctly" in {
    val map = SyncedMap()
    
    // 添加键值对
    map.add("key1", "value1")
    map.add("key2", 42)
    map.add("key3", List(1, 2, 3))
    
    // 验证能够正确获取
    map.get("key1") shouldBe Some("value1")
    map.get("key2") shouldBe Some(42)
    map.get("key3") shouldBe Some(List(1, 2, 3))
  }
  
  // 测试用例2: 获取不存在的键应该返回None
  it should "return None for non-existent keys" in {
    val map = SyncedMap()
    
    // 初始状态应该是空的
    map.get("nonexistent") shouldBe None
    
    // 添加一些数据后，仍然应该对不存在的键返回None
    map.add("existing", "value")
    map.get("nonexistent") shouldBe None
  }
  
  // 测试用例3: 覆盖已存在的键值对
  it should "overwrite existing key-value pairs" in {
    val map = SyncedMap()
    
    // 初始添加
    map.add("key", "original")
    map.get("key") shouldBe Some("original")
    
    // 覆盖相同的键
    map.add("key", "updated")
    map.get("key") shouldBe Some("updated")
  }
  
  // 测试用例4: 空字符串键处理
  it should "handle empty string keys" in {
    val map = SyncedMap()
    
    map.add("", "empty_key_value")
    map.get("") shouldBe Some("empty_key_value")
  }
  
  // 测试用例5: null值处理
  it should "handle null values" in {
    val map = SyncedMap()
    
    map.add("null_key", null)
    map.get("null_key") shouldBe Some(null)
  }
  
  // 测试用例6: 并发读写操作的线程安全性
  it should "be thread-safe during concurrent read and write operations" in {
    val map = SyncedMap()
    val executor: ExecutorService = Executors.newFixedThreadPool(10)
    val iterations = 1000
    
    try {
      // 创建写入任务
      val writeTasks = (0 until iterations).map { i =>
        executor.submit(new Runnable {
          override def run(): Unit = {
            map.add(s"key_$i", s"value_$i")
          }
        })
      }
      
      // 创建读取任务
      val readTasks = (0 until iterations).map { i =>
        executor.submit(new Runnable {
          override def run(): Unit = {
            // 尝试读取可能存在的键
            map.get(s"key_$i")
            // 读取不存在的键
            map.get(s"nonexistent_$i")
          }
        })
      }
      
      // 等待所有任务完成
      (writeTasks ++ readTasks).foreach(_.get(30, TimeUnit.SECONDS))
      
      // 验证最终状态 - 至少有一些键应该存在
      val existingKeys = (0 until iterations).count(i => map.get(s"key_$i").isDefined)
      existingKeys should be > 0
      
    } finally {
      executor.shutdown()
      if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
        executor.shutdownNow()
      }
    }
  }
  
  // 测试用例7: 高并发读取操作
  it should "handle high concurrent read operations" in {
    val map = SyncedMap()
    val executor: ExecutorService = Executors.newFixedThreadPool(20)
    val readerCount = 1000
    
    try {
      // 先添加一些数据
      (0 until 100).foreach(i => map.add(s"data_$i", i * 2))
      
      // 创建大量并发读取任务
      val readTasks = (0 until readerCount).map { _ =>
        executor.submit(new Runnable {
          override def run(): Unit = {
            // 随机读取存在的和不存在的键
            (0 until 10).foreach { i =>
              map.get(s"data_$i")
              map.get(s"missing_$i")
            }
          }
        })
      }
      
      // 等待所有读取任务完成
      readTasks.foreach(_.get(30, TimeUnit.SECONDS))
      
    } finally {
      executor.shutdown()
      if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
        executor.shutdownNow()
      }
    }
  }
  
  // 测试用例8: 混合类型值的支持
  it should "support different types of values" in {
    val map = SyncedMap()
    
    // 添加不同类型的值
    map.add("string", "hello")
    map.add("int", 123)
    map.add("double", 3.14)
    map.add("boolean", true)
    map.add("list", List(1, 2, 3))
    map.add("map", Map("nested" -> "value"))
    map.add("null", null)
    
    // 验证所有类型都能正确存储和检索
    map.get("string") shouldBe Some("hello")
    map.get("int") shouldBe Some(123)
    map.get("double") shouldBe Some(3.14)
    map.get("boolean") shouldBe Some(true)
    map.get("list") shouldBe Some(List(1, 2, 3))
    map.get("map") shouldBe Some(Map("nested" -> "value"))
    map.get("null") shouldBe Some(null)
  }
  
  // 测试用例9: 大量数据操作性能
  it should "handle large number of operations efficiently" in {
    val map = SyncedMap()
    val largeDataSetSize = 10000
    
    // 批量添加数据
    (0 until largeDataSetSize).foreach(i => map.add(s"key_$i", i))
    
    // 验证部分数据
    map.get("key_0") shouldBe Some(0)
    map.get(s"key_${largeDataSetSize - 1}") shouldBe Some(largeDataSetSize - 1)
    map.get("key_5000") shouldBe Some(5000)
    
    // 验证不存在的数据
    map.get("key_nonexistent") shouldBe None
  }
}
