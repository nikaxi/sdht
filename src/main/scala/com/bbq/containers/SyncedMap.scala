package com.bbq.containers

import java.util.concurrent.locks.ReentrantReadWriteLock
import scala.collection.mutable

class SyncedMap:
  private val lock = ReentrantReadWriteLock()
  private val data = mutable.Map.empty[String, Any]


  private inline def withWriteLock[T](inline op: =>T): T =
    lock.writeLock().lock()
    try op finally lock.writeLock().unlock()

  private inline def withReadLock[T](inline op: =>T): T =
    lock.readLock().lock()
    try op finally lock.readLock().unlock()

  def add(key: String, value: Any): Unit =
    withWriteLock(data.put(key, value))

  def get(key: String): Option[Any] =
    withReadLock(data.get(key))

  def has(key: String): Boolean =
    withReadLock(data.contains(key))

  def delete(key: String): Unit =
    withWriteLock(data.remove(key))

  def deleteMulti(keys: List[String]) =
    withWriteLock(keys.foreach(key => data.remove(key)))
    
  def clear(): Unit =
    withWriteLock(data.clear())
    
  def length(): Int =
    withReadLock(data.size)

object SyncedMap:
  def apply(): SyncedMap = new SyncedMap()