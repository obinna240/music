package com.osztech.music;

import com.google.api.core.ApiFuture;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.TopicName;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * To run, do gcloud auth application-default login, then
 * java -jar target/music-0.0.1-SNAPSHOT.jar <project-id> <topic-id>
 */
public class MusicApplication {

	public static void main(String... args) {
		if (args.length != 2) {
			System.out.println("Usage: MusicApplication <project-id> <topic-id>");
			return;
		}

		try {
			publisherExample(args[0], args[1]);
		} catch (Exception e) {
			System.err.println("Failed to publish Pub/Sub message: " + e.getMessage());
			e.printStackTrace(System.err);
			System.exit(1);
		}
	}

	public static void publisherExample(String projectId, String topicId)
			throws IOException, ExecutionException, InterruptedException {
		TopicName topicName = TopicName.of(projectId, topicId);

		Publisher publisher = null;
		try {
			// Create a publisher instance with default settings bound to the topic
			publisher = Publisher.newBuilder(topicName).build();

			String message = "Hello World!";
			ByteString data = ByteString.copyFromUtf8(message);
			PubsubMessage pubsubMessage = PubsubMessage.newBuilder().setData(data).build();

			// Once published, returns a server-assigned message id (unique within the topic)
			ApiFuture<String> messageIdFuture = publisher.publish(pubsubMessage);
			String messageId = messageIdFuture.get();
			System.out.println("Published message ID: " + messageId);
		} finally {
			if (publisher != null) {
				// When finished with the publisher, shutdown to free up resources.
				publisher.shutdown();
				publisher.awaitTermination(1, TimeUnit.MINUTES);
			}
		}
	}

}
