# X's Recommendation Algorithm

X's Recommendation Algorithm is a set of services and jobs that are responsible for serving feeds of posts and other content across all X product surfaces (e.g. For You Timeline, Search, Explore, Notifications). For an introduction to how the algorithm works, please refer to our [engineering blog](https://blog.x.com/engineering/en_us/topics/open-source/2023/twitter-recommendation-algorithm).

## Architecture

Product surfaces at X are built on a shared set of data, models, and software frameworks. The shared components included in this repository are listed below:

| Type | Component | Description |
|------------|------------|------------|
| Data | [tweetypie](tweetypie/server/README.md) | Core service that handles the reading and writing of post data. |
|      | [unified-user-actions](unified_user_actions/README.md) | Real-time stream of user actions on X. |
|      | [user-signal-service](user-signal-service/README.md) | Centralized platform to retrieve explicit (e.g. likes, replies) and implicit (e.g. profile visits, tweet clicks) user signals. |
| Model | [SimClusters](src/scala/com/twitter/simclusters_v2/README.md) | Community detection and sparse embeddings into those communities. |
|       | [TwHIN](https://github.com/twitter/the-algorithm-ml/blob/main/projects/twhin/README.md) | Dense knowledge graph embeddings for Users and Posts. |
|       | [trust-and-safety-models](trust_and_safety_models/README.md) | Models for detecting NSFW or abusive content. |
|       | [real-graph](src/scala/com/twitter/interaction_graph/README.md) | Model to predict the likelihood of an X User interacting with another User. |
|       | [tweepcred](src/scala/com/twitter/graph/batch/job/tweepcred/README) | Page-Rank algorithm for calculating X User reputation. |
|       | [recos-injector](recos-injector/README.md) | Streaming event processor for building input streams for [GraphJet](https://github.com/twitter/GraphJet) based services. |
|       | [graph-feature-service](graph-feature-service/README.md) | Serves graph features for a directed pair of users (e.g. how many of User A's following liked posts from User B). |
|       | [topic-social-proof](topic-social-proof/README.md) | Identifies topics related to individual posts. |
|       | [representation-scorer](representation-scorer/README.md) | Compute scores between pairs of entities (Users, Posts, etc.) using embedding similarity. |
| Software framework | [navi](navi/README.md) | High performance, machine learning model serving written in Rust. |
|                    | [product-mixer](product-mixer/README.md) | Software framework for building feeds of content. |
|                    | [timelines-aggregation-framework](timelines/data_processing/ml_util/aggregation_framework/README.md) | Framework for generating aggregate features in batch or real time. |
|                    | [representation-manager](representation-manager/README.md) | Service to retrieve embeddings (i.e. SimClusers and TwHIN). |
|                    | [twml](twml/README.md) | Legacy machine learning framework built on TensorFlow v1. |

## Getting Started

This repository contains multiple services and libraries, each with its own build and test configuration. Here is a general guide to get started.

### Prerequisites

*   **Bazel:** Most of the Scala and Java code in this repository is built using [Bazel](https://bazel.build/). You will need to install Bazel to build and test these components. Please follow the official installation instructions for your operating system.
*   **JDK:** A Java Development Kit (JDK) is required for building and running the Scala and Java services. A JDK version of 11 or higher is recommended.
*   **Other Dependencies:** Individual components may have other dependencies (e.g., Python, Rust). Please refer to the `README.md` file within each component's directory for specific setup instructions.

The product surfaces currently included in this repository are the For You Timeline and Recommended Notifications.

## How the Recommendation Algorithm Works

The X recommendation algorithm is designed to surface the most relevant and engaging content for each user. The process can be broken down into three main stages: candidate sourcing, ranking, and filtering.

### 1. Candidate Sourcing

This is the first step, where we gather potential posts (candidates) to show a user. The candidates come from two main sources:

*   **In-Network (People you follow):** The largest candidate source is the set of users you follow. We use a real-time search index to find the most recent and relevant posts from these accounts.
*   **Out-of-Network (People you don't follow):** To introduce you to new content, we find candidates from users you don't follow. This is done in two ways:
    *   **Social Graph Traversal:** We look at who you follow and what they've liked recently. The `user-tweet-entity-graph` (UTEG) service is a key component here, as it helps us find posts that are popular within your network.
    *   **Embedding Spaces:** We use embedding models like `SimClusters` and `TwHIN` to find users and posts that are similar to your interests. If you like posts about a certain topic, we'll find other posts and users related to that topic.

At the end of this stage, we have a large pool of potential candidates, often numbering in the hundreds.

### 2. Ranking

Once we have the candidates, we need to rank them to determine which ones are most likely to be interesting to you. This is done using a machine learning model, often referred to as the "Heavy Ranker."

*   **Feature Collection:** The model takes into account thousands of features about the post, the author, and you (the viewer). These features can include:
    *   **Post Features:** The age of the post, its language, and whether it has images or videos.
    *   **Engagement Features:** The number of likes, retweets, and replies it has received. The `user-signal-service` provides this real-time data.
    *   **Author Features:** The author's reputation (`tweepcred`) and your interaction history with them (`real-graph`).
    *   **Viewer Features:** Your past interactions, what topics you're interested in, and your predicted likelihood of engaging with the post.
*   **Scoring:** The Heavy Ranker model scores each candidate post. The higher the score, the more likely the post will be placed at the top of your timeline.

### 3. Filtering and Timeline Construction

After ranking, the final stage is to filter out any posts that shouldn't be shown and then construct the timeline that you see in the app.

*   **Visibility Filtering:** The `visibility-filters` service applies a set of rules to remove content that violates X's policies, such as NSFW or abusive content. It also handles other product-related filtering, like removing posts from users you've blocked or muted.
*   **Mixing and Serving:** The `home-mixer` service takes the final ranked and filtered list of posts and constructs your "For You" timeline. It may also mix in other content, such as ads or "Follow" recommendations.

This entire process, from sourcing candidates to serving the final timeline, happens in real-time every time you refresh your "For You" page. Your interactions (likes, replies, follows, etc.) are fed back into the system through the `unified-user-actions` service, continually refining and improving the recommendations you see.

### For You Timeline

The diagram below illustrates how major services and jobs interconnect to construct a For You Timeline.

![](docs/system-diagram.png)

The core components of the For You Timeline included in this repository are listed below:

| Type | Component | Description |
|------------|------------|------------|
| Candidate Source | [search-index](src/java/com/twitter/search/README.md) | Find and rank In-Network posts. ~50% of posts come from this candidate source. |
|                  | [tweet-mixer](tweet-mixer) | Coordination layer for fetching Out-of-Network tweet candidates from underlying compute services. |
|                  | [user-tweet-entity-graph](src/scala/com/twitter/recos/user_tweet_entity_graph/README.md) (UTEG)| Maintains an in memory User to Post interaction graph, and finds candidates based on traversals of this graph. This is built on the [GraphJet](https://github.com/twitter/GraphJet) framework. Several other GraphJet based features and candidate sources are located [here](src/scala/com/twitter/recos). |
|                  | [follow-recommendation-service](follow-recommendations-service/README.md) (FRS)| Provides Users with recommendations for accounts to follow, and posts from those accounts. |
| Ranking | [light-ranker](src/python/twitter/deepbird/projects/timelines/scripts/models/earlybird/README.md) | Light Ranker model used by search index (Earlybird) to rank posts. |
|         | [heavy-ranker](https://github.com/twitter/the-algorithm-ml/blob/main/projects/home/recap/README.md) | Neural network for ranking candidate posts. One of the main signals used to select timeline posts post candidate sourcing. |
| Post mixing & filtering | [home-mixer](home-mixer/README.md) | Main service used to construct and serve the Home Timeline. Built on [product-mixer](product-mixer/README.md). |
|                          | [visibility-filters](visibilitylib/README.md) | Responsible for filtering X content to support legal compliance, improve product quality, increase user trust, protect revenue through the use of hard-filtering, visible product treatments, and coarse-grained downranking. |
|                          | [timelineranker](timelineranker/README.md) | Legacy service which provides relevance-scored posts from the Earlybird Search Index and UTEG service. |

### Recommended Notifications

The core components of Recommended Notifications included in this repository are listed below:

| Type | Component | Description |
|------------|------------|------------|
| Service | [pushservice](pushservice/README.md) | Main recommendation service at X used to surface recommendations to our users via notifications.
| Ranking | [pushservice-light-ranker](pushservice/src/main/python/models/light_ranking/README.md) | Light Ranker model used by pushservice to rank posts. Bridges candidate generation and heavy ranking by pre-selecting highly-relevant candidates from the initial huge candidate pool. |
|         | [pushservice-heavy-ranker](pushservice/src/main/python/models/heavy_ranking/README.md) | Multi-task learning model to predict the probabilities that the target users will open and engage with the sent notifications. |

## Building and Testing

As mentioned in the prerequisites, this repository uses [Bazel](https://bazel.build/) for building and testing. However, please note that there is no top-level `WORKSPACE` or `BUILD` file that covers the entire repository. Instead, each major component or service (e.g., `home-mixer`, `tweetypie`, `pushservice`) has its own set of `BUILD.bazel` files.

To build or test a specific component, you will need to navigate to its directory. For example, to build the `home-mixer` service, you would run:

```bash
cd home-mixer
bazel build //...
```

Similarly, to run the tests for that component:

```bash
cd home-mixer
bazel test //...
```

We are working on a more unified build and test system for the future.

## Contributing

We invite the community to submit GitHub issues and pull requests for suggestions on improving the recommendation algorithm. We are working on tools to manage these suggestions and sync changes to our internal repository. Any security concerns or issues should be routed to our official [bug bounty program](https://hackerone.com/x) through HackerOne. We hope to benefit from the collective intelligence and expertise of the global community in helping us identify issues and suggest improvements, ultimately leading to a better X.

Read our blog on the open source initiative [here](https://blog.x.com/en_us/topics/company/2023/a-new-era-of-transparency-for-twitter).
