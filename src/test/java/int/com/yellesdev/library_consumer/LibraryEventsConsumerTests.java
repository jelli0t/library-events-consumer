package com.yellesdev.library_consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yellesdev.library_consumer.consumer.LibraryEventsConsumer;
import com.yellesdev.library_consumer.consumer.dto.BookDTO;
import com.yellesdev.library_consumer.consumer.dto.LibraryEventDTO;
import com.yellesdev.library_consumer.repository.LibraryEventRepository;
import com.yellesdev.library_consumer.repository.enums.LibraryEventType;
import com.yellesdev.library_consumer.service.LibraryEventService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.Resource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.context.jdbc.Sql;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@SpringBootTest
@EmbeddedKafka(
		topics = "${spring.kafka.topic}",
		partitions = 3
)
@TestPropertySource(
		properties = {
				"spring.kafka.consumer.bootstrap-servers=${spring.embedded.kafka.brokers}",
				"spring.kafka.producer.bootstrap-servers=${spring.embedded.kafka.brokers}"
		}
)
class LibraryEventsConsumerTests {

	@Value("classpath:events/new_library_event_01.json")
	private Resource newLibraryEvent;

	@Value("classpath:events/unhappy-flow/update_library_event_null.json")
	private Resource nonValidUpdateLibraryEvent;

	@Autowired
	EmbeddedKafkaBroker embeddedKafkaBroker;

	@Autowired
	KafkaTemplate<Integer, String> kafkaTemplate;

	@Autowired
	KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

	@MockitoSpyBean
	private LibraryEventsConsumer eventsConsumer;

	@MockitoSpyBean
	private LibraryEventService service;

	@Autowired
	private LibraryEventRepository repository;

	@Autowired
	private ObjectMapper objectMapper;

	private Consumer<Integer, String> consumer;

	@BeforeEach
	void setUp() {
		for (MessageListenerContainer container : kafkaListenerEndpointRegistry.getListenerContainers()) {
			ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
		}
	}

	@Test
	@Sql(
			scripts = "classpath:db.scripts/clean-up.sql",
			executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD
	)
	void Should_ConsumeLibraryEvent_When_NewBookEventCreated_And_VerifyRepo()
			throws IOException, InterruptedException {
		// When
		final var json = newLibraryEvent.getContentAsString(StandardCharsets.UTF_8);
		kafkaTemplate.sendDefault(json).join();

		CountDownLatch latch = new CountDownLatch(1);
		latch.await(2, TimeUnit.SECONDS);

		verify(eventsConsumer).listenLibraryEvent(
				argThat(arg ->
						arg.value().equals(json)
				));

		verify(service).processEvent(
				argThat(arg ->
						arg.value().equals(json)
								&& arg.key() == null
				));

		assert repository.count() == 1;
	}


	@Test
	@Sql(
			scripts = "classpath:db.scripts/clean-up.sql",
			executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD
	)
	void Should_ConsumeLibraryEvent_When_UpdatedBookEventSent_And_VerifyRepo()
			throws IOException, InterruptedException {
		// When
		final var json = newLibraryEvent.getContentAsString(StandardCharsets.UTF_8);
		kafkaTemplate.sendDefault(json).join();

		var updatedBook = BookDTO.builder()
				.id(10)
				.name("Stoner")
				.author("john Williams")
				.build();

		var eventDTO = LibraryEventDTO.builder()
				.id(1)
				.type(LibraryEventType.UPDATE)
				.book(updatedBook)
				.build();

		kafkaTemplate.sendDefault(objectMapper.writeValueAsString(eventDTO)).join();

		CountDownLatch latch = new CountDownLatch(1);
		latch.await(2, TimeUnit.SECONDS);

		verify(eventsConsumer).listenLibraryEvent(isA(ConsumerRecord.class));
		verify(service, times(2)).processEvent(isA(ConsumerRecord.class));

		assert repository.count() == 1;
		repository.findById(1).ifPresent(event -> {
			assert event.getId() == 1;
			assert event.getBook().getId() == updatedBook.id();
			assert event.getType().equals(LibraryEventType.UPDATE);
			assert event.getBook().getTitle().equals(updatedBook.name());
			assert event.getBook().getAuthor().equals(updatedBook.author());
		});

	}

	@Test
	@Sql(
			scripts = "classpath:db.scripts/clean-up.sql",
			executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD
	)
	void publishModifyLibraryEvent_999_LibraryEventId() throws JsonProcessingException, InterruptedException, ExecutionException, ExecutionException {
		//given
		Integer libraryEventId = 999;
		String json = "{\"id\":" + libraryEventId + ",\"libraryEventType\":\"UPDATE\",\"book\":{\"id\":456,\"name\":\"Kafka Using Spring Boot\",\"author\":\"Dilip\"}}";
		kafkaTemplate.sendDefault(libraryEventId, json).get();
		//when
		CountDownLatch latch = new CountDownLatch(1);
		latch.await(4, TimeUnit.SECONDS);


		verify(eventsConsumer, times(3)).listenLibraryEvent(isA(ConsumerRecord.class));
		verify(service, times(3)).processEvent(isA(ConsumerRecord.class));
	}

	@Test
	@Sql(
			scripts = "classpath:db.scripts/clean-up.sql",
			executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD
	)
	void publishModifyLibraryEvent_When_NullLibraryEventId()
            throws IOException, InterruptedException {
		//given
		final var json = nonValidUpdateLibraryEvent.getContentAsString(StandardCharsets.UTF_8);
		kafkaTemplate.sendDefault(null, json).join();

		//when
		CountDownLatch latch = new CountDownLatch(1);
		latch.await(3, TimeUnit.SECONDS);

		verify(eventsConsumer).listenLibraryEvent(isA(ConsumerRecord.class));
		verify(service).processEvent(isA(ConsumerRecord.class));
	}


	@Test
	@Sql(
			scripts = "classpath:db.scripts/clean-up.sql",
			executionPhase = Sql.ExecutionPhase.AFTER_TEST_METHOD
	)
	void publishModifyLibraryEvent_When_NullLibraryEventId_Where_RetryTopic()
			throws IOException, InterruptedException {
		//given
		final var json = nonValidUpdateLibraryEvent.getContentAsString(StandardCharsets.UTF_8);
		kafkaTemplate.sendDefault(null, json).join();

		//when
		CountDownLatch latch = new CountDownLatch(1);
		latch.await(3, TimeUnit.SECONDS);

		verify(eventsConsumer).listenLibraryEvent(isA(ConsumerRecord.class));
		verify(service).processEvent(isA(ConsumerRecord.class));

		var consumerProps = KafkaTestUtils.consumerProps("test-group", "true", embeddedKafkaBroker);
		consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

		this.consumer = new DefaultKafkaConsumerFactory<>(
				consumerProps,
				new IntegerDeserializer(),
				new StringDeserializer()
		).createConsumer();

		embeddedKafkaBroker.consumeFromAllEmbeddedTopics(consumer);

		var records = KafkaTestUtils.getRecords(consumer);
	}
}
