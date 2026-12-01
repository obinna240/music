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
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;

/** Generates Avro-compatible music reviews for every genre in the schema. */

/**
 * to publish use the arguments in order
 *
 * compute-1-367804 — Google Cloud project ID
 * reviews — Pub/Sub topic ID
 * 100 — total reviews to publish
 * 42 — random seed, so the generated data is repeatable
 * 8 — number of genres to use, starting from the schema’s genre order
 * 300 — number of songs to choose across those genres for reviews
 *
 * run it as
 * mvn exec:java -Dexec.mainClass=com.osztech.music.MusicReviewGenerator -Dexec.args="compute-1-367804 reviews 100 42 8 300"
 */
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
			reviews.add(createReview(i, seed, random, now, selection));
		}

		return reviews;
	}

	/** Returns the number of distinct titles available in the generated catalog. */
	public static int songCatalogSize() {
		return Arrays.stream(SONGS_BY_GENRE).mapToInt(songs -> songs.length).sum();
	}

	/**
	 * Publishes a bounded continuous stream as:
	 * <project-id> <topic-id> <review-count> <seed> <genre-count> <song-count>.
	 */
	public static void main(String[] args) {
		if (args.length != 6) {
			System.err.println("Usage: MusicReviewGenerator <project-id> <topic-id> "
					+ "<review-count> <seed> <genre-count> <song-count>");
			System.exit(2);
		}

		try {
			String projectId = args[0];
			String topicId = args[1];
			int reviewCount = Integer.parseInt(args[2]);
			long seed = Long.parseLong(args[3]);
			int genreCount = Integer.parseInt(args[4]);
			int songCount = Integer.parseInt(args[5]);
			publishReviewStream(projectId, topicId, reviewCount, seed, genreCount, songCount);
		} catch (IllegalArgumentException e) {
			System.err.println("Invalid arguments: " + e.getMessage());
			System.exit(2);
		} catch (Exception e) {
			System.err.println("Failed to publish review stream: " + e.getMessage());
			e.printStackTrace(System.err);
			System.exit(1);
		}
	}

	public static void publishReviewStream(
			String projectId, String topicId, int reviewCount, long seed, int genreCount, int songCount)
			throws Exception {
		if (reviewCount < genreCount) {
			throw new IllegalArgumentException("Review count must be at least the genre count.");
		}
		Selection selection = createSelection(genreCount, songCount, seed);
		TopicName topicName = TopicName.of(projectId, topicId);

		Encoding encoding;
		try (TopicAdminClient topicAdmin = TopicAdminClient.create()) {
			Topic topic = topicAdmin.getTopic(topicName);
			encoding = topic.getSchemaSettings().getEncoding();
		}
		if (encoding != Encoding.BINARY && encoding != Encoding.JSON) {
			throw new IllegalStateException("Pub/Sub topic must have an Avro schema with BINARY or JSON encoding.");
		}

		Publisher publisher = Publisher.newBuilder(topicName).build();
		Random random = new Random(seed);
		long now = Instant.now().toEpochMilli();
		try {
			for (int i = 0; i < reviewCount; i++) {
				GenericRecord review = createReview(i, seed, random, now, selection);
				byte[] data = encodeReview(review, encoding);
				PubsubMessage message = PubsubMessage.newBuilder()
						.setData(ByteString.copyFrom(data))
						.putAttributes("genre", review.get("genre").toString())
						.putAttributes("song_id", review.get("song_id").toString())
						.build();
				ApiFuture<String> result = publisher.publish(message);
				System.out.printf("Published review %d/%d (message ID %s)%n", i + 1, reviewCount, result.get());
			}
		} finally {
			publisher.shutdown();
			publisher.awaitTermination(1, java.util.concurrent.TimeUnit.MINUTES);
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

	private static GenericRecord createReview(int index, long seed, Random random, long now, Selection selection) {
		int genreIndex = selection.genreIndexes().get(index % selection.genreIndexes().size());
		List<String> songs = selection.songsByGenre().get(genreIndex);
		String song = songs.get(random.nextInt(songs.size()));
		Location location = LOCATIONS[random.nextInt(LOCATIONS.length)];
		int rating = 1 + random.nextInt(5);
		GenericRecord review = new GenericData.Record(REVIEW_SCHEMA);
		review.put("song_name", song);
		review.put("song_id", stableId(seed, song, 0));
		review.put("user_id", stableId(seed, "user", index));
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

	private static String stableId(long seed, String kind, int index) {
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
