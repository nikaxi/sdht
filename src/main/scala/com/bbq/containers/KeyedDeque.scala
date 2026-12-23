package com.bbq.containers

class KeyedDeque [K, V] {
  // K 必须是String
  private val map = new java.util.HashMap[K, java.util.Deque[V]]
  // 多线程安全的add
  def add(key: K, value: V): Unit = synchronized {
    val deque = map.get(key)
    if (deque == null) {
      val newDeque = new java.util.LinkedList[V]
      newDeque.add(value)
      map.put(key, newDeque)
    } else {
      deque.add(value)
    }
  }
  
  def get(key: K): Option[V] = synchronized {
    val deque = map.get(key)
    if (deque == null) {
      None
    } else {
      Some(deque.removeFirst())
    }
  }
  
}
