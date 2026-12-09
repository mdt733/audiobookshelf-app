package com.audiobookshelf.app.player

import android.content.Context
import android.net.Uri
import android.net.ConnectivityManager
import com.audiobookshelf.app.data.DownloadUsingCellularSetting
import com.audiobookshelf.app.data.StreamingUsingCellularSetting
import com.audiobookshelf.app.device.DeviceManager
import com.audiobookshelf.app.data.PlaybackSession
import com.google.android.exoplayer2.C
import com.google.android.exoplayer2.ExoPlayer
import com.google.android.exoplayer2.MediaItem
import com.google.android.exoplayer2.Player
import com.google.android.exoplayer2.database.StandaloneDatabaseProvider
import com.google.android.exoplayer2.extractor.ExtractorOutput
import com.google.android.exoplayer2.extractor.ExtractorsFactory
import com.google.android.exoplayer2.extractor.SeekMap
import com.google.android.exoplayer2.source.BundledExtractorsAdapter
import com.google.android.exoplayer2.source.ProgressiveMediaExtractor
import com.google.android.exoplayer2.source.ProgressiveMediaSource
import com.google.android.exoplayer2.upstream.DataReader
import com.google.android.exoplayer2.upstream.DataSource
import com.google.android.exoplayer2.upstream.DataSpec
import com.google.android.exoplayer2.upstream.LoadErrorHandlingPolicy
import com.google.android.exoplayer2.upstream.cache.*
import java.io.File
import java.io.IOException
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.withContext

/** A bounded, opportunistic disk cache for direct-play streams only. */
internal class RollingAudioCache(
    context: Context,
    session: PlaybackSession,
    private val mediaItems: List<MediaItem>,
    upstream: DataSource.Factory
) {
  companion object {
    private const val CHUNK = 1024L * 1024
    private const val AHEAD_MS = 120 * 60 * 1000L
    private const val BEHIND_MS = 10 * 60 * 1000L
    private var cacheLimitBytes = 256L * 1024 * 1024
    private var sharedCache: SimpleCache? = null

    // One SimpleCache per process. In-flight reads can finish when a service is
    // replaced, without racing a second instance opening the same directory.
    @Synchronized
    private fun getCache(context: Context): SimpleCache =
        sharedCache ?: run {
          val selected = DeviceManager.deviceData.deviceSettings?.streamingCacheMiB ?: 256
          cacheLimitBytes = selected.coerceIn(50, 512).toLong() * 1024 * 1024
          SimpleCache(
              File(context.cacheDir, "streaming-audio"),
              LeastRecentlyUsedCacheEvictor(cacheLimitBytes),
              StandaloneDatabaseProvider(context.applicationContext)
          ).also { sharedCache = it }
        }
  }

  private val disk = getCache(context)
  private val connectivity = context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager

  private fun canPrefetch(): Boolean {
    // The normal player retains its existing streaming permission handling.
    // Automatic additional transfers must never override a metered-data choice.
    if (connectivity.activeNetwork == null) return false
    if (!connectivity.isActiveNetworkMetered) return true
    val settings = DeviceManager.deviceData.deviceSettings ?: return false
    return settings.streamingUsingCellular == StreamingUsingCellularSetting.ALWAYS &&
        settings.downloadUsingCellular == DownloadUsingCellularSetting.ALWAYS
  }
  private val scope = listOf(session.serverConnectionConfigId, session.serverAddress, session.userId)
  private val sessionId = session.id
  private data class Track(val uri: Uri, val key: String, val size: Long, val duration: Long)
  private fun key(parts: List<Any?>): String =
      MessageDigest.getInstance("SHA-256")
          .digest(parts.joinToString("") { value ->
            val text = value?.toString()
            if (text == null) "-1:" else "${text.length}:$text"
          }.toByteArray(Charsets.UTF_8))
          .joinToString("") { "%02x".format(it.toInt() and 0xff) }

  private fun sessionKey(uri: Uri): String = key(scope + listOf("session", sessionId, uri))

  private val tracks = mediaItems.mapIndexed { index, item ->
    val uri = requireNotNull(item.localConfiguration).uri
    val track = session.audioTracks[index]
    val metadata = track.metadata
    val size = metadata?.size ?: C.LENGTH_UNSET.toLong()
    // Server playback URLs may change on every play request. Use the original
    // file identity only when the server also supplies revision metadata.
    val cacheKey = if (scope.all { !it.isNullOrBlank() } &&
        !session.libraryItemId.isNullOrBlank() && !track.contentUrl.isBlank() &&
        metadata?.mtimeMs != null && metadata.mtimeMs!! > 0 && size > 0) {
      key(scope + listOf("file-v1", session.libraryItemId, session.episodeId,
          track.contentUrl, metadata.relPath, size, metadata.mtimeMs, metadata.ctimeMs))
    } else {
      sessionKey(uri)
    }
    Track(uri, cacheKey, size, track.durationMs)
  }
  private val keys = tracks.associate { it.uri to it.key }
  private val seekMaps = ConcurrentHashMap<Int, SeekMap>()

  init {
    // Direct-play tracks are the original files. Supply their known length so
    // limiting hole reservations does not hide the resource length from Exo.
    for (track in tracks) {
      // Never reuse a redirect recorded for an expired session URL.
      if (ContentMetadata.getRedirectedUri(disk.getContentMetadata(track.key)) != null) {
        disk.applyContentMetadataMutations(track.key,
            ContentMetadataMutations.setRedirectedUri(ContentMetadataMutations(), null))
      }
      if (track.size > 0 &&
          ContentMetadata.getContentLength(disk.getContentMetadata(track.key)) == C.LENGTH_UNSET.toLong()) {
        disk.applyContentMetadataMutations(track.key,
            ContentMetadataMutations.setContentLength(ContentMetadataMutations(), track.size))
      }
    }
  }

  // Exo normally reserves an entire uncached tail. Limit reservations when the
  // file length is known so playback and prefetch can cache disjoint ranges.
  private val boundedCache = object : Cache by disk {
    private fun bounded(key: String, length: Long): Long {
      if (ContentMetadata.getContentLength(disk.getContentMetadata(key)) == C.LENGTH_UNSET.toLong()) {
        return length
      }
      return if (length == C.LENGTH_UNSET.toLong()) CHUNK else minOf(length, CHUNK)
    }
    override fun startReadWriteNonBlocking(key: String, position: Long, length: Long): CacheSpan? =
        disk.startReadWriteNonBlocking(key, position, bounded(key, length))
    override fun startReadWrite(key: String, position: Long, length: Long): CacheSpan =
        disk.startReadWrite(key, position, bounded(key, length))
  }

  private val factory = CacheDataSource.Factory()
      .setCache(boundedCache)
      .setUpstreamDataSourceFactory(upstream)
      .setFlags(CacheDataSource.FLAG_IGNORE_CACHE_ON_ERROR)
      .setCacheKeyFactory { spec -> keys[spec.uri] ?: sessionKey(spec.uri) }

  fun mediaSource(index: Int, extractors: ExtractorsFactory, retry: LoadErrorHandlingPolicy): ProgressiveMediaSource {
    // Wrap the adapter rather than the individual extractors, preserving Exo's
    // format detection and its special MP3 seeking behaviour.
    val extractorFactory = ProgressiveMediaExtractor.Factory {
      val adapter = BundledExtractorsAdapter(extractors)
      object : ProgressiveMediaExtractor by adapter {
        override fun init(reader: DataReader, uri: Uri, headers: Map<String, List<String>>,
                          position: Long, length: Long, output: ExtractorOutput) {
          val wrapped = object : ExtractorOutput by output {
            override fun seekMap(seekMap: SeekMap) {
              output.seekMap(seekMap)
              seekMaps[index] = seekMap
            }
          }
          adapter.init(reader, uri, headers, position, length, wrapped)
        }
      }
    }
    return ProgressiveMediaSource.Factory(factory, extractorFactory)
        .setLoadErrorHandlingPolicy(retry).createMediaSource(mediaItems[index])
  }

  private data class Range(val track: Track, val start: Long, val end: Long)

  private fun range(index: Int, start: Long, end: Long): Range? {
    val track = tracks[index]
    val size = ContentMetadata.getContentLength(disk.getContentMetadata(track.key))
    if (size <= 0 || track.duration <= 0 || end <= start) return null
    val map = seekMaps[index]
    if (map != null && map.isSeekable && map.javaClass.simpleName != "IndexSeeker") {
      val from = if (start == 0L) 0L else map.getSeekPoints(start * 1000).first.position
      val to = if (end >= track.duration) size else
        map.getSeekPoints(end * 1000).second.position + CHUNK
      return Range(track, from.coerceIn(0, size), to.coerceIn(0, size))
    }
    // A future track has no extractor yet. A prefix based on its average rate
    // is only speculative; playback itself never seeks using this estimate.
    if (start == 0L) {
      val to = if (end >= track.duration) size else
        (size.toDouble() * end / track.duration).toLong() + CHUNK
      return Range(track, 0, to.coerceIn(0, size))
    }
    return null
  }

  // Estimate contiguous media time, stopping at the first missing byte range.
  // Never interpret the total cache size (which may include other books) as
  // playable time. A partial file without a reliable map is unknown.
  fun cachedAheadMs(player: ExoPlayer): Long? {
    val index = player.currentMediaItemIndex
    if (index !in tracks.indices || player.playbackState == Player.STATE_IDLE) return null
    var total = 0L
    for (i in index until tracks.size) {
      val track = tracks[i]
      val size = ContentMetadata.getContentLength(disk.getContentMetadata(track.key))
      if (size <= 0 || track.duration <= 0) return if (i == index) null else total
      val start = if (i == index) player.currentPosition.coerceIn(0, track.duration) else 0L
      if (start >= track.duration) continue
      val map = seekMaps[i]
      if (disk.getCachedLength(track.key, 0, size) == size) {
        total += track.duration - start
        continue
      }
      if (map == null || !map.isSeekable || map.javaClass.simpleName == "IndexSeeker") {
        return if (i == index) null else total
      }
      val from = map.getSeekPoints(start * 1000).first.position
      if (from < 0 || from >= size) return total
      val bytes = disk.getCachedLength(track.key, from, size - from)
      if (bytes <= 0) return total
      if (from + bytes >= size) {
        total += track.duration - start
        continue
      }
      // Seek maps describe approximate byte boundaries, not decoded samples.
      // Leave a margin at the edge of a partial span.
      val safeEnd = from + bytes - 64 * 1024
      var low = start
      var high = track.duration
      while (high - low > 1000) {
        val mid = low + (high - low) / 2
        if (map.getSeekPoints(mid * 1000).second.position <= safeEnd) low = mid
        else high = mid
      }
      return total + low - start
    }
    return total
  }

  fun isNetworkAvailable(): Boolean = connectivity.activeNetwork != null

  /** Run on the player's application thread; only byte transfers run on IO. */
  suspend fun prefetch(player: ExoPlayer) {
    val buffer = ByteArray(64 * 1024)
    while (currentCoroutineContext().isActive) {
      if (!canPrefetch()) {
        delay(3000)
        continue
      }
      val index = player.currentMediaItemIndex
      if (player.playbackState != Player.STATE_READY || !player.playWhenReady ||
          index !in tracks.indices ||
          (player.bufferedPosition - player.currentPosition < 15_000 &&
              tracks[index].duration - player.currentPosition > 15_000)) {
        delay(2000)
        continue
      }

      val position = player.currentPosition
      val ranges = mutableListOf<Range>()
      var remaining = AHEAD_MS
      var byteBudget = cacheLimitBytes * 3 / 4
      for (i in index until tracks.size) {
        val duration = tracks[i].duration
        val from = if (i == index) position.coerceIn(0, duration.coerceAtLeast(0)) else 0L
        if (duration <= from) continue
        val end = minOf(duration, from + remaining)
        val planned = range(i, from, end) ?: break
        planned.let {
          val capped = it.copy(end = minOf(it.end, it.start + byteBudget))
          if (capped.end > capped.start) {
            ranges.add(capped)
            byteBudget -= capped.end - capped.start
          }
        }
        remaining -= (end - from).coerceAtLeast(0)
        if (remaining <= 0 || byteBudget <= 0) break
      }
      // Forward audio has priority. Include preceding files in the rewind
      // window when their ranges are known, without inventing a seek map.
      var rewindTime = BEHIND_MS
      var rewindBytes = cacheLimitBytes / 8
      for (i in index downTo 0) {
        val end = if (i == index) position.coerceIn(0, tracks[i].duration.coerceAtLeast(0)) else tracks[i].duration
        if (end <= 0) continue
        val start = (end - rewindTime).coerceAtLeast(0)
        range(i, start, end)?.let {
          val capped = it.copy(start = maxOf(it.start, it.end - rewindBytes))
          if (capped.end > capped.start) {
            ranges.add(capped)
            rewindBytes -= capped.end - capped.start
          }
        }
        rewindTime -= end - start
        if (rewindTime <= 0 || rewindBytes <= 0) break
      }

      val result = withContext(Dispatchers.IO) {
        try {
          ranges.any { fillOne(it, buffer) }
        } catch (_: IOException) {
          false // The player owns error reporting; prefetch is best effort.
        }
      }
      delay(if (result) 100 else 3000)
    }
  }

  private suspend fun fillOne(range: Range, buffer: ByteArray): Boolean {
    var position = range.start
    while (position < range.end) {
      currentCoroutineContext().ensureActive()
      val span = disk.getCachedLength(range.track.key, position, range.end - position)
      if (span > 0) {
        position += span
        continue
      }
      val length = minOf(-span, CHUNK)
      if (length <= 0) return false
      // Do not wait for a hole reserved by the foreground loader.
      val reservation = boundedCache.startReadWriteNonBlocking(range.track.key, position, length)
      if (reservation == null) {
        position += length
        continue
      }
      if (reservation.isCached) continue
      boundedCache.releaseHoleSpan(reservation)

      val before = disk.getCachedBytes(range.track.key, position, length)
      val source = factory.createDataSource()
      try {
        source.open(DataSpec.Builder().setUri(range.track.uri).setPosition(position)
            .setLength(length).build())
        var left = length
        while (left > 0) {
          currentCoroutineContext().ensureActive()
          val read = source.read(buffer, 0, minOf(left, buffer.size.toLong()).toInt())
          if (read == C.RESULT_END_OF_INPUT) break
          if (read == 0) break
          left -= read
        }
      } finally {
        source.close()
      }
      // A foreground reader may have won the reservation between our probe
      // and open(). Do not report progress or spin on an uncached bypass read.
      return disk.getCachedBytes(range.track.key, position, length) > before
    }
    return false
  }
}
