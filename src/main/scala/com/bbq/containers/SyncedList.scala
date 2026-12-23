package com.bbq.containers

import java.util.concurrent.locks.ReentrantReadWriteLock

class SyncedList[T]:
  private var list = List.empty[T]
  private val lock =  ReentrantReadWriteLock()

  private inline def withWriteLock[T](inline op: => T): T =
    lock.writeLock().lock()
    try op finally lock.writeLock().unlock()

  private inline def withReadLock[T](inline op: => T): T =
    lock.readLock().lock()
    try op finally lock.readLock().unlock()


  def front(): Option[T] = withReadLock(list.headOption)

  def last(): Option[T] = withReadLock(list.lastOption)

  def pushFront(item:  T): T = withWriteLock {
    list = list.prepended(item)
    item
  }

  def pushBack(item:  T): T = withWriteLock {
    list = list.appended(item)
    item
  }

