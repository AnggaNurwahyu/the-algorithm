package com.twitter.tweetypie.repository

import com.twitter.stitch.Stitch
import com.twitter.tweetypie.TweetId
import com.twitter.tweetypie.core.TweetResult

/**
 * Defines the repository responsible for fetching a `TweetResult`.
 * A `TweetResult` contains the hydrated tweet and additional metadata.
 */
object TweetResultRepository {
  /**
   * The type definition for a `TweetResultRepository`. It is a function that takes a `TweetId`
   * and `TweetQuery.Options` and returns a `Stitch` of a `TweetResult`.
   */
  type Type = (TweetId, TweetQuery.Options) => Stitch[TweetResult]

  /**
   * A decorator that short-circuits requests for invalid tweet IDs (those less than or equal to 0)
   * by immediately returning `Stitch.NotFound`. This prevents invalid IDs from propagating
   * to downstream services.
   *
   * @param repo The `TweetResultRepository` to decorate.
   * @return A decorated `TweetResultRepository` that handles invalid tweet IDs.
   */
  def shortCircuitInvalidIds(repo: Type): Type = {
    case (tweetId, _) if tweetId <= 0 => Stitch.NotFound
    case (tweetId, options) => repo(tweetId, options)
  }
}
