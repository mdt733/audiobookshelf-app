package com.audiobookshelf.app.player

import com.google.android.exoplayer2.upstream.cache.Cache
import com.google.android.exoplayer2.upstream.cache.CacheSpan
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.lang.reflect.Proxy
import java.util.TreeSet

/** Policy tests only: no Android runtime, network, or actual audio required. */
class BookCacheEvictorTest {
  private class Fixture(limit: Long = 100) {
    val evictor = RollingAudioCache.BookCacheEvictor(limit)
    val spans = mutableSetOf<CacheSpan>()
    val cache: Cache = Proxy.newProxyInstance(
        Cache::class.java.classLoader, arrayOf(Cache::class.java)
    ) { _, method, args ->
      when (method.name) {
        "getKeys" -> spans.map { it.key }.toSet()
        "getCachedSpans" -> TreeSet(spans.filter { it.key == args[0] })
        "getCacheSpace" -> spans.sumOf { it.length }
        "removeResource" -> { spans.removeAll { it.key == args[0] }; null }
        "removeSpan" -> { spans.remove(args[0]); null }
        else -> error("Unexpected cache operation: ${method.name}")
      }
    } as Cache

    fun add(key: String, position: Long, length: Long, touched: Long = 0): CacheSpan {
      val span = CacheSpan(key, position, length, touched, File("unused"))
      spans.add(span)
      evictor.onSpanAdded(cache, span)
      return span
    }

    fun select(vararg keys: String) = evictor.select(cache, keys.toSet())
  }

  @Test fun switchingBooksRemovesOldAudio() {
    val f = Fixture()
    f.add("old", 0, 40)
    f.add("new", 0, 30)
    f.select("new")
    assertEquals(setOf("new"), f.cache.keys)
    assertEquals(30L, f.cache.cacheSpace)
  }

  @Test fun reopeningBookPreservesItsTracks() {
    val f = Fixture()
    f.select("chapter1", "chapter2")
    f.add("chapter1", 0, 40)
    f.add("chapter2", 0, 30)
    f.select("chapter1", "chapter2")
    assertEquals(70L, f.cache.cacheSpace)
  }

  @Test fun obsoleteWriterCannotRestoreOldBook() {
    val f = Fixture()
    f.select("old")
    f.add("old", 0, 40)
    f.select("new")
    f.add("old", 40, 20)
    assertFalse(f.evictor.accepts("old"))
    assertEquals(0L, f.cache.cacheSpace)
  }

  @Test fun windowOutranksRecentButDistantAudio() {
    val f = Fixture()
    f.select("book")
    val useful = f.add("book", 0, 40, 1)
    val distant = f.add("book", 500, 40, 99)
    f.evictor.setWindow(mapOf("book" to listOf(0L until 100L)))
    f.add("book", 40, 40, 100)
    assertTrue(useful in f.spans)
    assertFalse(distant in f.spans)
    assertEquals(80L, f.cache.cacheSpace)
  }

  @Test fun storagePressureRetainsMostRecentlyTouchedOutsideWindow() {
    val f = Fixture()
    f.select("book")
    val oldest = f.add("book", 0, 40, 1)
    val newer = f.add("book", 40, 40, 2)
    f.add("book", 80, 40, 3)
    assertFalse(oldest in f.spans)
    assertTrue(newer in f.spans)
    assertTrue(f.cache.cacheSpace <= 100L)
  }

  @Test fun incomingWriteMakesRoomBeforeCommit() {
    val f = Fixture()
    f.select("book")
    f.add("book", 0, 60)
    f.evictor.onStartFile(f.cache, "book", 60, 50)
    assertTrue(f.cache.cacheSpace + 50 <= 100L)
  }

  @Test fun uncachedPlaybackClearsTemporaryAudio() {
    val f = Fixture()
    f.select("book")
    f.add("book", 0, 50)
    f.select()
    f.add("book", 50, 20)
    assertEquals(0L, f.cache.cacheSpace)
  }
}
