package com.osztech.music;

import com.google.api.core.ApiFuture;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.Encoding;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.Topic;
import com.google.pubsub.v1.TopicName;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;

/** Generates schema-compatible music reviews and publishes them to Pub/Sub. */
public final class MusicReviewGenerator {
	private static final Schema REVIEW_SCHEMA = loadSchema();
	private static final String[] GENRES = {
			"RnB", "Rock", "Blues", "Jazz", "Gospel", "Soul", "Afrobeats", "Pop"
	};
	private static final Location[] LOCATIONS = {
			new Location("United Kingdom", "EU"),
			new Location("Nigeria", "AFRICA"),
			new Location("United States", "NAMERICA"),
			new Location("Brazil", "SAMERICA"),
			new Location("Japan", "ASIA"),
			new Location("Australia", "AUSTRALIA"),
			new Location("South Africa", "AFRICA"),
			new Location("France", "EU")
	};
	private static final String[][] FEATURED_SONGS_BY_GENRE = {
			{"Good Days", "Cranes in the Sky", "Adorn"},
			{"Dream On", "Seven Nation Army", "Everlong"},
			{"The Thrill Is Gone", "Pride and Joy", "I'd Rather Go Blind"},
			{"Take Five", "So What", "Misty"},
			{"Amazing Grace", "Total Praise", "His Eye Is on the Sparrow"},
			{"A Change Is Gonna Come", "Ain't No Sunshine", "Let's Stay Together"},
			{"Ye", "Essence", "Calm Down"},
			{"Levitating", "Bad Romance", "Flowers"}
	};
	private static final String[][] SONG_THEMES_BY_GENRE = {
			{"Velvet Hour", "Slow Motion", "City Lights", "Golden Silence", "Open Roads", "Blue Lantern",
					"Sweet Escape", "Paper Moon", "Warm Rain", "Sunday Morning", "Neon Promise", "Soft Landing",
					"Honey Skies", "Quiet Storm", "Silver Lining", "Midnight Call", "Easy Feeling", "Last Dance"},
			{"Iron Horizon", "Broken Compass", "Wild River", "Static Heart", "Red Sky", "Fever Dream",
					"Burning Bridges", "Long Way Home", "Rising Tide", "Thunder Road", "Electric Crown", "No Turning Back",
					"Fading Signal", "Northern Lights", "Heavy Weather", "Rebel Ground", "Bright Fuse", "Final Hour"},
			{"Dusty Window", "Blacktop Morning", "Lone Train", "River Bend", "Copper Wire", "Old Photograph",
					"Bent Nail", "Lowdown Sunday", "Gravel Road", "Red Clay", "Whiskey Weather", "Back Porch",
					"Empty Bottle", "Deep Water", "Tin Roof", "Hard Times", "Westbound", "Blue Smoke"},
			{"Autumn Chord", "Quiet Avenue", "Blue Room", "Velvet Notes", "Distant Harbor", "Glass Ceiling",
					"Silver Street", "After Hours", "Soft Focus", "Hidden Garden", "Amber Light", "Cloud Atlas",
					"Night Window", "Small Hours", "Open Circle", "Last Train", "Still Life", "Moonlit Steps"},
			{"Morning Mercy", "Open Hands", "Grace Abounds", "New Season", "Shelter Song", "Higher Ground",
					"Steady Light", "Good Soil", "River of Hope", "Everlasting", "Faithful Road", "Joy Comes",
					"Lifted Voice", "Safe Harbor", "Fresh Wind", "Light Within", "Great Is Your Love", "Homeward"},
			{"Common Ground", "Gentle Fire", "New Day", "Open Door", "Free to Be", "Kindred Soul",
					"Human Nature", "Better Together", "One More Chance", "True Colors", "Carry On", "Heart of Gold",
					"Higher Love", "World in Motion", "Sweet Return", "All We Need", "Keep the Faith", "Good Company"},
			{"Golden Palm", "Lagos Nights", "Island Rhythm", "New Dawn", "Palmwine Story", "City Groove",
					"Sunrise Market", "Dance Floor", "Sweet Surrender", "Home Again", "Drum and Fire", "Coastal Road",
					"Good Energy", "Moon over Lagos", "Easy Weekend", "Bright Future", "One Love", "Moving Forward"},
			{"High Definition", "Dancing Alone", "Color Me", "Bright Side", "Electric Summer", "Heartbeat City",
					"Big Picture", "Perfect Timing", "Light It Up", "Out of Reach", "Lucky Star", "Wide Awake",
					"Better Days", "Fast Lane", "Golden Hour", "New Favorite", "Wild at Heart", "All Night"}
	};
	private static final String[][] SONGS_BY_GENRE = buildSongCatalog();
	private static final String[] REVIEWS = {
			"A memorable performance with a great melody.",
			"The arrangement is fresh and the vocals stand out.",
			"A strong track that gets better with every listen.",
			"The rhythm and production make this one special.",
			"An enjoyable song with a lasting impression."
	};
	private static final String[] USERNAME_ADJECTIVES = {
			"jazzy", "mellow", "golden", "rhythmic", "dreamy", "bright", "velvet", "cosmic"
	};
	private static final String[] USERNAME_NOUNS = {
			"listener", "melody", "record", "groove", "chorus", "headphone", "vinyl", "stereo"
	};

	private MusicReviewGenerator() {
	}

	/** Generates reviews using every genre and song in the catalog. */
	public static List<GenericRecord> generateReviews(int count, long seed) {
		return generateReviews(count, seed, GENRES.length, songCatalogSize());
	}

	/** Generates reviews from the requested leading genres and selected songs. */
	public static List<GenericRecord> generateReviews(int count, long seed, int genreCount, int songCount) {
		if (count < 0) {
			throw new IllegalArgumentException("Review count must be zero or greater.");
		}
		Selection selection = createSelection(genreCount, songCount, seed);
		if (count < genreCount) {
			throw new IllegalArgumentException("Review count must be at least the genre count.");
		}

		Random random = new Random(seed);
		List<GenericRecord> reviews = new ArrayList<>(count);
		long now = Instant.now().toEpochMilli();

		for (int i = 0; i < count; i++) {
			reviews.add(createReview(i, seed, random, now, selection, false));
		}

		return reviews;
	}

	/** Returns the number of distinct titles available in the generated catalog. */
	public static int songCatalogSize() {
		return Arrays.stream(SONGS_BY_GENRE).mapToInt(songs -> songs.length).sum();
	}

	/** Supports batch and continuous-stream publishing from Maven or a Java command. */
	public static void main(String[] args) {
		try {
			if (args.length == 0) {
				printUsage();
				System.exit(2);
			}
			switch (args[0]) {
				case "batch" -> runBatch(args);
				case "stream" -> runStream(args);
				default -> {
					printUsage();
					System.exit(2);
				}
			}
		} catch (IllegalArgumentException e) {
			System.err.println("Invalid arguments: " + e.getMessage());
			System.exit(2);
		} catch (Exception e) {
			System.err.println("Failed to publish review stream: " + e.getMessage());
			e.printStackTrace(System.err);
			System.exit(1);
		}
	}

	private static void runBatch(String[] args) throws Exception {
		if (args.length != 7) {
			printUsage();
			throw new IllegalArgumentException("Batch mode requires six values after 'batch'.");
		}
		String projectId = args[1];
		String topicId = args[2];
		int reviewCount = Integer.parseInt(args[3]);
		long seed = Long.parseLong(args[4]);
		int genreCount = Integer.parseInt(args[5]);
		int songCount = Integer.parseInt(args[6]);
		publishBatch(projectId, topicId, reviewCount, seed, genreCount, songCount);
	}

	private static void runStream(String[] args) throws Exception {
		if (args.length != 6 && args.length != 7) {
			printUsage();
			throw new IllegalArgumentException("Stream mode requires four values and an optional interval.");
		}
		String projectId = args[1];
		String topicId = args[2];
		long seed = Long.parseLong(args[3]);
		int genreCount = Integer.parseInt(args[4]);
		int songCount = Integer.parseInt(args[5]);
		long intervalMillis = args.length == 7 ? Long.parseLong(args[6]) : 1_000L;
		publishContinuousStream(projectId, topicId, seed, genreCount, songCount, intervalMillis);
	}

	private static void printUsage() {
		System.err.println("Batch:  MusicReviewGenerator batch <project-id> <topic-id> <review-count> "
				+ "<seed> <genre-count> <song-count>");
		System.err.println("Stream: MusicReviewGenerator stream <project-id> <topic-id> <seed> "
				+ "<genre-count> <song-count> [interval-ms]");
	}

	public static void publishBatch(
			String projectId, String topicId, int reviewCount, long seed, int genreCount, int songCount)
			throws Exception {
		if (reviewCount < genreCount) {
			throw new IllegalArgumentException("Review count must be at least the genre count.");
		}
		Selection selection = createSelection(genreCount, songCount, seed);
		TopicName topicName = TopicName.of(projectId, topicId);
		Encoding encoding = getTopicEncoding(topicName);
		Publisher publisher = Publisher.newBuilder(topicName).build();
		Random random = new Random(seed);
		long now = Instant.now().toEpochMilli();
		try {
			for (int i = 0; i < reviewCount; i++) {
				GenericRecord review = createReview(i, seed, random, now, selection, false);
				ApiFuture<String> result = publishReview(publisher, review, encoding);
				System.out.printf("Published review %d/%d (message ID %s)%n", i + 1, reviewCount, result.get());
			}
		} finally {
			shutdownPublisher(publisher);
		}
	}

	public static void publishContinuousStream(
			String projectId, String topicId, long seed, int genreCount, int songCount, long intervalMillis)
			throws Exception {
		if (intervalMillis < 1) {
			throw new IllegalArgumentException("Stream interval must be at least 1 millisecond.");
		}
		Selection selection = createSelection(genreCount, songCount, seed);
		TopicName topicName = TopicName.of(projectId, topicId);
		Encoding encoding = getTopicEncoding(topicName);
		Publisher publisher = Publisher.newBuilder(topicName).build();
		Random random = new Random(seed);
		Thread shutdownHook = new Thread(() -> shutdownPublisher(publisher), "music-review-publisher-shutdown");
		Runtime.getRuntime().addShutdownHook(shutdownHook);
		long index = 0;
		try {
			System.out.printf("Streaming reviews every %d ms. Press Ctrl+C to stop.%n", intervalMillis);
			while (!Thread.currentThread().isInterrupted()) {
				GenericRecord review = createReview(index, seed, random, Instant.now().toEpochMilli(), selection, true);
				String messageId = publishReview(publisher, review, encoding).get();
				System.out.printf("Published review %d (user %s, message ID %s)%n",
						index + 1, review.get("user_id"), messageId);
				index++;
				try {
					Thread.sleep(intervalMillis);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
		} finally {
			try {
				Runtime.getRuntime().removeShutdownHook(shutdownHook);
			} catch (IllegalStateException ignored) {
				// The JVM is already shutting down; the hook will flush the publisher.
			}
			shutdownPublisher(publisher);
		}
	}

	private static Encoding getTopicEncoding(TopicName topicName) throws IOException {
		try (TopicAdminClient topicAdmin = TopicAdminClient.create()) {
			Topic topic = topicAdmin.getTopic(topicName);
			Encoding encoding = topic.getSchemaSettings().getEncoding();
			if (encoding != Encoding.BINARY && encoding != Encoding.JSON) {
				throw new IllegalStateException("Pub/Sub topic must have an Avro schema with BINARY or JSON encoding.");
			}
			return encoding;
		}
	}

	private static ApiFuture<String> publishReview(Publisher publisher, GenericRecord review, Encoding encoding)
			throws IOException {
		PubsubMessage message = PubsubMessage.newBuilder()
				.setData(ByteString.copyFrom(encodeReview(review, encoding)))
				.putAttributes("genre", review.get("genre").toString())
				.putAttributes("song_id", review.get("song_id").toString())
				.build();
		return publisher.publish(message);
	}

	private static void shutdownPublisher(Publisher publisher) {
		publisher.shutdown();
		try {
			publisher.awaitTermination(1, TimeUnit.MINUTES);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	private static byte[] encodeReview(GenericRecord review, Encoding encoding) throws IOException {
		ByteArrayOutputStream output = new ByteArrayOutputStream();
		DatumWriter<GenericRecord> writer = new GenericDatumWriter<>(REVIEW_SCHEMA);
		Encoder encoder = encoding == Encoding.BINARY
				? EncoderFactory.get().directBinaryEncoder(output, null)
				: EncoderFactory.get().jsonEncoder(REVIEW_SCHEMA, output);
		writer.write(review, encoder);
		encoder.flush();
		return output.toByteArray();
	}

	private static GenericRecord createReview(
			long index, long seed, Random random, long now, Selection selection, boolean randomUsername) {
		int genreIndex = selection.genreIndexes().get((int) (index % selection.genreIndexes().size()));
		List<String> songs = selection.songsByGenre().get(genreIndex);
		String song = songs.get(random.nextInt(songs.size()));
		Location location = LOCATIONS[random.nextInt(LOCATIONS.length)];
		int rating = 1 + random.nextInt(5);
		GenericRecord review = new GenericData.Record(REVIEW_SCHEMA);
		review.put("song_name", song);
		review.put("song_id", stableId(seed, song, 0));
		review.put("user_id", randomUsername ? randomUsername(random) : stableId(seed, "user", index));
		review.put("review_rating", rating);
		review.put("review", rating <= 2
				? "Not quite what I expected, but there are a few good moments."
				: REVIEWS[random.nextInt(REVIEWS.length)]);
		review.put("review_timestamp", now - random.nextInt(365 * 24 * 60) * 60_000L);
		review.put("review_country", location.country());
		review.put("review_region", enumSymbol("review_region", location.region()));
		review.put("genre", enumSymbol("genre", GENRES[genreIndex]));
		return review;
	}

	private static String randomUsername(Random random) {
		String base = USERNAME_ADJECTIVES[random.nextInt(USERNAME_ADJECTIVES.length)] + "_"
				+ USERNAME_NOUNS[random.nextInt(USERNAME_NOUNS.length)];
		return base + "_" + UUID.randomUUID().toString().substring(0, 8);
	}

	private static Selection createSelection(int genreCount, int songCount, long seed) {
		if (genreCount < 1 || genreCount > GENRES.length) {
			throw new IllegalArgumentException("Genre count must be between 1 and " + GENRES.length + ".");
		}
		int maxSongs = 0;
		for (int i = 0; i < genreCount; i++) {
			maxSongs += SONGS_BY_GENRE[i].length;
		}
		if (songCount < genreCount || songCount > maxSongs) {
			throw new IllegalArgumentException("Song count must be at least the genre count and no more than "
					+ maxSongs + " for the selected genres.");
		}

		List<Integer> genreIndexes = new ArrayList<>(genreCount);
		Map<Integer, List<String>> selectedSongs = new HashMap<>();
		Map<Integer, List<String>> availableSongs = new HashMap<>();
		int[] nextSongIndex = new int[genreCount];
		Random selectionRandom = new Random(seed);
		for (int i = 0; i < genreCount; i++) {
			genreIndexes.add(i);
			selectedSongs.put(i, new ArrayList<>());
			List<String> genreSongs = new ArrayList<>(Arrays.asList(SONGS_BY_GENRE[i]));
			Collections.shuffle(genreSongs, selectionRandom);
			availableSongs.put(i, genreSongs);
		}

		int selectedCount = 0;
		while (selectedCount < songCount) {
			boolean addedSong = false;
			for (int genreIndex : genreIndexes) {
				List<String> genreSongs = availableSongs.get(genreIndex);
				int next = nextSongIndex[genreIndex];
				if (selectedCount < songCount && next < genreSongs.size()) {
					selectedSongs.get(genreIndex).add(genreSongs.get(next));
					nextSongIndex[genreIndex]++;
					selectedCount++;
					addedSong = true;
				}
			}
			if (!addedSong) {
				throw new IllegalArgumentException("Not enough catalog songs for the requested genre and song counts.");
			}
		}
		return new Selection(List.copyOf(genreIndexes), selectedSongs);
	}

	private static String[][] buildSongCatalog() {
		String[][] catalog = new String[GENRES.length][];
		for (int genreIndex = 0; genreIndex < GENRES.length; genreIndex++) {
			int targetSize = genreIndex < 4 ? 38 : 37;
			List<String> titles = new ArrayList<>(targetSize);
			titles.addAll(Arrays.asList(FEATURED_SONGS_BY_GENRE[genreIndex]));
			for (String theme : SONG_THEMES_BY_GENRE[genreIndex]) {
				if (titles.size() < targetSize) {
					titles.add("After the " + theme);
				}
				if (titles.size() < targetSize) {
					titles.add(theme + " on the Horizon");
				}
			}
			catalog[genreIndex] = titles.toArray(String[]::new);
		}
		return catalog;
	}

	private static GenericData.EnumSymbol enumSymbol(String fieldName, String value) {
		Schema fieldSchema = REVIEW_SCHEMA.getField(fieldName).schema();
		Schema enumSchema = fieldSchema.getTypes().stream()
				.filter(schema -> schema.getType() == Schema.Type.ENUM)
				.findFirst()
				.orElseThrow(() -> new IllegalStateException("No enum schema for " + fieldName));
		return new GenericData.EnumSymbol(enumSchema, value);
	}

	private static String stableId(long seed, String kind, long index) {
		String value = seed + ":" + kind + ":" + index;
		return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.UTF_8)).toString();
	}

	private static Schema loadSchema() {
		try (InputStream schemaStream = MusicReviewGenerator.class.getResourceAsStream("/music-review.avsc")) {
			if (schemaStream == null) {
				throw new IllegalStateException("Could not find music-review.avsc on the classpath.");
			}
			return new Schema.Parser().parse(schemaStream);
		} catch (IOException e) {
			throw new ExceptionInInitializerError(e);
		}
	}

	private record Location(String country, String region) {
	}

	private record Selection(List<Integer> genreIndexes, Map<Integer, List<String>> songsByGenre) {
	}
}
