package errand4s

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

object LocalWakeup:
  private val listeners = new ConcurrentHashMap[AnyRef, CopyOnWriteArrayList[() => Unit]]()

  def register(owner: AnyRef, listener: () => Unit): AutoCloseable =
    val list = listeners.computeIfAbsent(owner, _ => new CopyOnWriteArrayList[() => Unit]())
    list.add(listener): Unit
    () => {
      list.remove(listener): Unit
      if list.isEmpty then listeners.remove(owner, list): Unit
    }

  def signal(owner: AnyRef): Unit =
    val list = listeners.get(owner)
    if list != null then list.forEach(listener => listener())
