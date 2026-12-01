# To run and generate

## Maven batch

```commandline
mvn exec:java -Dexec.mainClass=com.osztech.music.MusicReviewGenerator -Dexec.args="batch <project-id> <topic-id> 100 42 8 300"
```
The batch command is:

```commandline
 mvn exec:java -Dexec.mainClass=com.osztech.music.MusicReviewGenerator -Dexec.args="compute-1-367804 reviews 100 42 8 300"
```

batch <project-id> <topic-id> <review-count> <seed> <genre-count> <song-count>
- batch selects one-time publishing.
- project-id and topic-id identify the Pub/Sub destination.
- review-count is how many reviews to publish.
- seed makes the generated review data repeatable.
- genre-count selects that many genres, in schema order.
- song-count selects the pool of songs used for reviews.

## Maven streaming
The stream command is:
  
stream <project-id> <topic-id> <seed> <genre-count> <song-count> [interval-ms]
- It publishes continuously until stopped with Ctrl+C. Each review gets a randomly generated username. interval-ms is the delay between messages; it defaults to 1000 milliseconds if omitted.

```commandline
mvn exec:java -Dexec.mainClass=com.osztech.music.MusicReviewGenerator -Dexec.args="stream <project-id> <topic-id> 42 8 300 1000"
```
## To dockerize

```commandline
docker build -t music-review-generator:local .
docker run --rm music-review-generator:local batch <project-id> <topic-id> 100 42 8 300
docker run --rm music-review-generator:local stream <project-id> <topic-id> 42 8 300 1000
```

