package com.twitter.tweetypie
package repository

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import com.twitter.finagle.tracing.Trace
import com.twitter.servo.cache._
import com.twitter.servo.repository._
import com.twitter.servo.util.Transformer
import com.twitter.snowflake.id.SnowflakeId
import com.twitter.stitch.Stitch
import com.twitter.tweetypie.client_id.ClientIdHelper
import com.twitter.tweetypie.core.FilteredState.Unavailable.BounceDeleted
import com.twitter.tweetypie.core.FilteredState.Unavailable.TweetDeleted
import com.twitter.tweetypie.core._
import com.twitter.tweetypie.repository.CachedBounceDeleted.isBounceDeleted
import com.twitter.tweetypie.repository.CachedBounceDeleted.toBounceDeletedTweetResult
import com.twitter.tweetypie.thriftscala.CachedTweet
import com.twitter.util.Base64Long

/**
 * Defines the cache key for a tweet.
 *
 * @param cacheVersion The version of the cache, used for invalidation.
 * @param id The ID of the tweet.
 */
case class TweetKey(cacheVersion: Int, id: TweetId)
    extends ScopedCacheKey("t", "t", cacheVersion, Base64Long.toBase64(id))

/**
 * A factory for creating `TweetKey` instances.
 *
 * @param cacheVersion The version of the cache.
 */
case class TweetKeyFactory(cacheVersion: Int) {
  val fromId: TweetId => TweetKey = (id: TweetId) => TweetKey(cacheVersion, id)
  val fromTweet: Tweet => TweetKey = (tweet: Tweet) => fromId(tweet.id)
  val fromCachedTweet: CachedTweet => TweetKey = (ms: CachedTweet) => fromTweet(ms.tweet)
}

/**
 * Helper methods for working with cached bounce-deleted tweets.
 * "Bounce deleted" is a specific type of tweet deletion, and this object
 * provides utilities for creating and identifying these tweets in the cache.
 */
object CachedBounceDeleted {
  /**
   * Creates a `CachedTweet` representation of a bounce-deleted tweet.
   */
  def toBounceDeletedCachedTweet(tweetId: TweetId): CachedTweet =
    CachedTweet(
      tweet = Tweet(id = tweetId),
      isBounceDeleted = Some(true)
    )

  /**
   * Checks if a `Cached[CachedTweet]` is a bounce-deleted tweet.
   */
  def isBounceDeleted(cached: Cached[CachedTweet]): Boolean =
    cached.status == CachedValueStatus.Found &&
      cached.value.flatMap(_.isBounceDeleted).contains(true)

  /**
   * Creates a `TweetResult` representation of a bounce-deleted tweet.
   */
  def toBounceDeletedTweetResult(tweetId: TweetId): TweetResult =
    TweetResult(
      TweetData(
        tweet = Tweet(id = tweetId),
        isBounceDeleted = true
      )
    )

  /**
   * Checks if a `TweetResult` is a bounce-deleted tweet.
   */
  def isBounceDeleted(tweetResult: TweetResult): Boolean =
    tweetResult.value.isBounceDeleted
}

/**
 * A cache transformer that converts a `Cache[TweetId, Cached[TweetData]]` into a
 * `Cache[TweetId, Cached[TweetResult]]`. This allows the caching layer to work with
 * `TweetResult` objects while storing the more granular `TweetData` objects.
 */
object TweetResultCache {
  def apply(
    tweetDataCache: Cache[TweetId, Cached[TweetData]]
  ): Cache[TweetId, Cached[TweetResult]] = {
    val transformer: Transformer[Cached[TweetResult], Cached[TweetData]] =
      new Transformer[Cached[TweetResult], Cached[TweetData]] {
        def to(cached: Cached[TweetResult]) =
          Return(cached.map(_.value))

        def from(cached: Cached[TweetData]) =
          Return(cached.map(TweetResult(_)))
      }

    new KeyValueTransformingCache(
      tweetDataCache,
      transformer,
      identity
    )
  }
}

/**
 * A cache transformer that converts a `Cache[TweetKey, Cached[CachedTweet]]` into a
 * `Cache[TweetId, Cached[TweetData]]`. This allows for storing `CachedTweet` objects
 * while working with `TweetData` objects in the application logic.
 */
object TweetDataCache {
  def apply(
    cachedTweetCache: Cache[TweetKey, Cached[CachedTweet]],
    tweetKeyFactory: TweetId => TweetKey
  ): Cache[TweetId, Cached[TweetData]] = {
    val transformer: Transformer[Cached[TweetData], Cached[CachedTweet]] =
      new Transformer[Cached[TweetData], Cached[CachedTweet]] {
        def to(cached: Cached[TweetData]) =
          Return(cached.map(_.toCachedTweet))

        def from(cached: Cached[CachedTweet]) =
          Return(cached.map(c => TweetData.fromCachedTweet(c, cached.cachedAt)))
      }

    new KeyValueTransformingCache(
      cachedTweetCache,
      transformer,
      tweetKeyFactory
    )
  }
}

/**
 * Provides functions for calculating the time-to-live (TTL) of cache tombstones.
 * Tombstones are used to cache the fact that a tweet was not found, preventing
 * repeated lookups for non-existent tweets.
 */
object TombstoneTtl {
  import CachedResult._

  /**
   * Returns a fixed TTL for all tombstones.
   */
  def fixed(ttl: Duration): CachedNotFound[TweetId] => Duration =
    _ => ttl

  /**
   * Calculates a TTL that increases linearly with the age of the tweet.
   * This is useful for caching tombstones for older tweets for a longer duration.
   *
   * @param min The minimum TTL.
   * @param max The maximum TTL.
   * @param from The age at which to start increasing the TTL.
   * @param to The age at which to stop increasing the TTL.
   */
  def linear(
    min: Duration,
    max: Duration,
    from: Duration,
    to: Duration
  ): CachedNotFound[TweetId] => Duration = {
    val rate = (max - min).inMilliseconds / (to - from).inMilliseconds.toDouble
    cached => {
      if (SnowflakeId.isSnowflakeId(cached.key)) {
        val age = cached.cachedAt - SnowflakeId(cached.key).time
        if (age <= from) min
        else if (age >= to) max
        else min + (age - from) * rate
      } else {
        // When it's not a snowflake id, cache it for the maximum time.
        max
      }
    }
  }

  /**
   * Checks if a given tombstone has expired based on its TTL.
   *
   * @param tombstoneTtl A function to calculate the TTL for the tombstone.
   * @param cached The cached tombstone.
   * @return `true` if the tombstone has expired, `false` otherwise.
   */
  def isExpired(
    tombstoneTtl: CachedNotFound[TweetId] => Duration,
    cached: CachedNotFound[TweetId]
  ): Boolean =
    Time.now - cached.cachedAt > tombstoneTtl(cached)
}

object CachingTweetRepository {
  import CachedResult._
  import CachedResultAction._

  val failuresLog: Logger = Logger("com.twitter.tweetypie.repository.CachingTweetRepoFailures")

  /**
   * Creates a caching layer for a `TweetResultRepository`.
   *
   * This repository sits in front of an underlying `TweetResultRepository` (e.g., `ManhattanTweetRepository`)
   * and caches the results. It handles caching of found tweets, deleted tweets (tombstones), and
   * bounce-deleted tweets. It uses a `LockingCache` to prevent thundering herds.
   *
   * @param cache The underlying locking cache to use.
   * @param tombstoneTtl A function to calculate the TTL for not-found tombstones.
   * @param stats A StatsReceiver for recording metrics.
   * @param clientIdHelper A helper for getting the client ID from the request context.
   * @param logCacheExceptions A Gate to control whether to log cache exceptions.
   * @param underlying The `TweetResultRepository` to cache results for.
   * @return A caching `TweetResultRepository`.
   */
  def apply(
    cache: LockingCache[TweetId, Cached[TweetResult]],
    tombstoneTtl: CachedNotFound[TweetId] => Duration,
    stats: StatsReceiver,
    clientIdHelper: ClientIdHelper,
    logCacheExceptions: Gate[Unit] = Gate.False,
  )(
    underlying: TweetResultRepository.Type
  ): TweetResultRepository.Type = {
    val cachingRepo: ((TweetId, TweetQuery.Options)) => Stitch[TweetResult] =
      CacheStitch[(TweetId, TweetQuery.Options), TweetId, TweetResult](
        repo = underlying.tupled,
        cache = StitchLockingCache(
          underlying = cache,
          picker = new TweetRepoCachePicker[TweetResult](_.value.cachedAt)
        ),
        queryToKey = _._1, // extract tweet id from (TweetId, TweetQuery.Options)
        handler = mkHandler(tombstoneTtl, stats, logCacheExceptions, clientIdHelper),
        cacheable = cacheable
      )

    (tweetId, options) =>
      if (options.cacheControl.readFromCache) {
        cachingRepo((tweetId, options))
      } else {
        underlying(tweetId, options)
      }
  }

  /**
   * A partial function that determines whether a given `TweetResult` should be cached,
   * and if so, how. It handles different cases like `NotFound`, `TweetDeleted`, and
   * `BounceDeleted`. Regular found tweets are not cached here; they are handled by
   * `TweetHydration.cacheChanges`.
   */
  val cacheable: CacheStitch.Cacheable[(TweetId, TweetQuery.Options), TweetResult] = {
    case ((tweetId, options), tweetResult) =>
      if (!options.cacheControl.writeToCache) {
        None
      } else {
        tweetResult match {
          // Write stitch.NotFound as a NotFound cache entry
          case Throw(com.twitter.stitch.NotFound) =>
            Some(StitchLockingCache.Val.NotFound)

          // Write FilteredState.TweetDeleted as a Deleted cache entry
          case Throw(TweetDeleted) =>
            Some(StitchLockingCache.Val.Deleted)

          // Write BounceDeleted as a Found cache entry, with the CachedTweet.isBounceDeleted flag.
          // servo.cache.thriftscala.CachedValueStatus.Deleted tombstones do not allow for storing
          // app-defined metadata.
          case Throw(BounceDeleted) =>
            Some(StitchLockingCache.Val.Found(toBounceDeletedTweetResult(tweetId)))

          // Regular found tweets are not written to cache here - instead the cacheable result is
          // written to cache via TweetHydration.cacheChanges
          case Return(_: TweetResult) => None

          // Don't write other exceptions back to cache
          case _ => None
        }
      }
  }

  /**
   * A helper object for logging structured data about cache failures.
   */
  object LogLens {
    private[this] val mapper = new ObjectMapper().registerModule(DefaultScalaModule)

    /**
     * Logs a structured message with default data included.
     *
     * @param logger The logger to use.
     * @param clientIdHelper A helper to get the client ID.
     * @param data Additional data to include in the log message.
     */
    def logMessage(logger: Logger, clientIdHelper: ClientIdHelper, data: (String, Any)*): Unit = {
      val allData = data ++ defaultData(clientIdHelper)
      val msg = mapper.writeValueAsString(Map(allData: _*))
      logger.info(msg)
    }

    private def defaultData(clientIdHelper: ClientIdHelper): Seq[(String, Any)] = {
      val viewer = TwitterContext()
      Seq(
        "client_id" -> clientIdHelper.effectiveClientId,
        "trace_id" -> Trace.id.traceId.toString,
        "audit_ip" -> viewer.flatMap(_.auditIp),
        "application_id" -> viewer.flatMap(_.clientApplicationId),
        "user_agent" -> viewer.flatMap(_.userAgent),
        "authenticated_user_id" -> viewer.flatMap(_.authenticatedUserId)
      )
    }
  }

  /**
   * Creates a `Handler` for the `CacheStitch`. This handler defines how to interpret
   * the results from the cache (e.g., `CachedFound`, `CachedNotFound`) and translates
   * them into actions like `HandleAsHit` or `HandleAsMiss`. It also handles expiring
   * tombstones based on their TTL.
   *
   * @param tombstoneTtl A function to calculate the TTL for not-found tombstones.
   * @param stats A StatsReceiver for recording metrics.
   * @param logCacheExceptions A Gate to control whether to log cache exceptions.
   * @param clientIdHelper A helper for getting the client ID from the request context.
   * @return A `Handler` for processing cache results.
   */
  def mkHandler(
    tombstoneTtl: CachedNotFound[TweetId] => Duration,
    stats: StatsReceiver,
    logCacheExceptions: Gate[Unit],
    clientIdHelper: ClientIdHelper,
  ): Handler[TweetId, TweetResult] = {
    val baseHandler = defaultHandler[TweetId, TweetResult]
    val cacheErrorState = HydrationState(modified = false, cacheErrorEncountered = true)
    val cachedFoundCounter = stats.counter("cached_found")
    val notFoundCounter = stats.counter("not_found")
    val cachedNotFoundAsNotFoundCounter = stats.counter("cached_not_found_as_not_found")
    val cachedNotFoundAsMissCounter = stats.counter("cached_not_found_as_miss")
    val cachedDeletedCounter = stats.counter("cached_deleted")
    val cachedBounceDeletedCounter = stats.counter("cached_bounce_deleted")
    val failedCounter = stats.counter("failed")
    val otherCounter = stats.counter("other")

    {
      case res @ CachedFound(_, tweetResult, _, _) =>
        if (isBounceDeleted(tweetResult)) {
          cachedBounceDeletedCounter.incr()
          HandleAsFailed(FilteredState.Unavailable.BounceDeleted)
        } else {
          cachedFoundCounter.incr()
          baseHandler(res)
        }

      case res @ NotFound(_) =>
        notFoundCounter.incr()
        baseHandler(res)

      // expires NotFound tombstones if old enough
      case cached @ CachedNotFound(_, _, _) =>
        if (TombstoneTtl.isExpired(tombstoneTtl, cached)) {
          cachedNotFoundAsMissCounter.incr()
          HandleAsMiss
        } else {
          cachedNotFoundAsNotFoundCounter.incr()
          HandleAsNotFound
        }

      case CachedDeleted(_, _, _) =>
        cachedDeletedCounter.incr()
        HandleAsFailed(FilteredState.Unavailable.TweetDeleted)

      // don't attempt to write back to cache on a cache read failure
      case Failed(k, t) =>
        // After result is found, mark it with cacheErrorEncountered
        failedCounter.incr()

        if (logCacheExceptions()) {
          LogLens.logMessage(
            failuresLog,
            clientIdHelper,
            "type" -> "cache_failed",
            "tweet_id" -> k,
            "throwable" -> t.getClass.getName
          )
        }

        TransformSubAction[TweetResult](HandleAsDoNotCache, _.mapState(_ ++ cacheErrorState))

      case res =>
        otherCounter.incr()
        baseHandler(res)
    }

  }
}

/**
 * A `LockingCache.Picker` for use with `CachingTweetRepository` which prevents overwriting
 * values in the cache that are newer than the value being written. This helps prevent
 * race conditions where a slow read/hydrate/write cycle would overwrite a more recent
 * update to the cache.
 */
class TweetRepoCachePicker[T](cachedAt: T => Option[Time]) extends LockingCache.Picker[Cached[T]] {
  private val newestPicker = new PreferNewestCached[T]

  override def apply(newValue: Cached[T], oldValue: Cached[T]): Option[Cached[T]] = {
    oldValue.status match {
      // never overwrite a `Deleted` tombstone via read-through.
      case CachedValueStatus.Deleted => None

      // only overwrite a `Found` value with an update based off of that same cache entry.
      case CachedValueStatus.Found =>
        newValue.value.flatMap(cachedAt) match {
          // if prevCacheAt is the same as oldValue.cachedAt, then the value in cache hasn't changed
          case Some(prevCachedAt) if prevCachedAt == oldValue.cachedAt => Some(newValue)
          // otherwise, the value in cache has changed since we read it, so don't overwrite
          case _ => None
        }

      // we may hit an expired/older tombstone, which should be safe to overwrite with a fresh
      // tombstone of a new value returned from Manhattan.
      case CachedValueStatus.NotFound => newestPicker(newValue, oldValue)

      // we shouldn't see any other CachedValueStatus, but if we do, play it safe and don't
      // overwrite (it will be as if the read that triggered this never happened)
      case _ => None
    }
  }
}
