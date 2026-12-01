package com.osztech.music;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** Generates Avro-compatible music reviews for every genre in the schema. */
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
	private static final String[][] SONGS_BY_GENRE = {
			{"Good Days", "Cranes in the Sky", "Adorn"},
			{"Dream On", "Seven Nation Army", "Everlong"},
			{"The Thrill Is Gone", "Pride and Joy", "I'd Rather Go Blind"},
			{"Take Five", "So What", "Misty"},
			{"Amazing Grace", "Total Praise", "His Eye Is on the Sparrow"},
			{"A Change Is Gonna Come", "Ain't No Sunshine", "Let's Stay Together"},
			{"Ye", "Essence", "Calm Down"},
			{"Levitating", "Bad Romance", "Flowers"}
	};
	private static final String[] REVIEWS = {
			"A memorable performance with a great melody.",
			"The arrangement is fresh and the vocals stand out.",
			"A strong track that gets better with every listen.",
			"The rhythm and production make this one special.",
			"An enjoyable song with a lasting impression."
	};

	private MusicReviewGenerator() {
	}

	/**
	 * Generates records in a round-robin genre order. The seed makes the generated
	 * values reproducible apart from their review timestamps.
	 */
	public static List<GenericRecord> generateReviews(int count, long seed) {
		if (count < 0) {
			throw new IllegalArgumentException("Review count must be zero or greater.");
		}

		Random random = new Random(seed);
		List<GenericRecord> reviews = new ArrayList<>(count);
		long now = Instant.now().toEpochMilli();

		for (int i = 0; i < count; i++) {
			int genreIndex = i % GENRES.length;
			Location location = LOCATIONS[random.nextInt(LOCATIONS.length)];
			int rating = 1 + random.nextInt(5);
			GenericRecord review = new GenericData.Record(REVIEW_SCHEMA);
			review.put("song_name", pickSong(genreIndex, random));
			review.put("song_id", stableId(seed, "song", i));
			review.put("user_id", stableId(seed, "user", i));
			review.put("review_rating", rating);
			review.put("review", rating <= 2
					? "Not quite what I expected, but there are a few good moments."
					: REVIEWS[random.nextInt(REVIEWS.length)]);
			review.put("review_timestamp", now - random.nextInt(365 * 24 * 60) * 60_000L);
			review.put("review_country", location.country());
			review.put("review_region", enumSymbol("review_region", location.region()));
			review.put("genre", enumSymbol("genre", GENRES[genreIndex]));
			reviews.add(review);
		}

		return reviews;
	}

	/** Runs as a plain Java application: <number-of-reviews> <random-seed>. */
	public static void main(String[] args) {
		if (args.length != 2) {
			System.err.println("Usage: MusicReviewGenerator <number-of-reviews> <random-seed>");
			System.exit(2);
		}

		try {
			int count = Integer.parseInt(args[0]);
			long seed = Long.parseLong(args[1]);
			for (GenericRecord review : generateReviews(count, seed)) {
				System.out.println(review);
			}
		} catch (IllegalArgumentException e) {
			System.err.println("Invalid arguments: " + e.getMessage());
			System.exit(2);
		}
	}

	private static String pickSong(int genreIndex, Random random) {
		String[] songs = SONGS_BY_GENRE[genreIndex];
		return songs[random.nextInt(songs.length)];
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
}
