package org.example.kafka.common.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

/**
 * KafkaConfig 클래스입니다.
 * <p>
 * TODO: 클래스의 역할을 작성하세요.
 * </p>
 *
 * @author 재원
 * @version 1.0
 * @since 2026. 1. 6.
 */
@Configuration
@EnableKafka
public class KafkaConfig {

	@Value("${spring.kafka.bootstrap-servers}")
	private String bootstrapServers;

	// Producer Factory를 만들어줄 예정이다.
	// Producer에 필요한 설정들을 다 지정해 줄 예정이다.

	@Bean
	public ProducerFactory<String, String> stringProducerFactory() {

		// 프로듀서 설정을 넣어줄 것이다.
		Map<String, Object> props = new HashMap<>();
		// kafka 서버 위치
		props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

		// spring에서 kafka로 값을 보낼 때 어떻게 보낼 것인지 key, value
		props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

		// 1개의 파티션에만 보낸다! 서버가 시작되고 종료될 때까지 1개의파티션에만 메시지를 produce ->
		// 데이터 균등 분배를 위한 설정
		props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class.getName());

		return new DefaultKafkaProducerFactory<>(props);
	}

	// kafkaTemplate을 만들 예정입니다.
	// spring boot와 kafka가 통신할 수 있게 의사 소통을 전달해주는 친구
	@Bean
	public KafkaTemplate<String, String> stringKafkaTemplate() {
		return new KafkaTemplate<>(stringProducerFactory());
	}

	// Consumer쪽 설정을 진행할 예정이다.
	// ConsumerFactory -> Consumer에 필요한 설정들을 넣어줄 예정이다.
	@Bean
	public ConsumerFactory<String, String> stringConsumerFactory() {

		// Consumer에 필요한 설정값들을 넣어줄 예정이다.
		Map<String, Object> props = new HashMap<>();

		// kafka 서버와 통신하기 위해서 넣어줌
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

		// 해당 팩토리가 관리할 Consumer Group을 지정해주면 됩니다.
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "simple-string-group3");

		// key, value String 타입으로 역직렬화
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

		// 최초로 Consumer Group이 kafka에서 값을 가져올건데 어디서부터 가져올 것인지 -> offset을 처음부터 가져올 것인지
		// 지금 들어오는 데이터 부터 가져올 것인지
		// 0번 offset 부터 지금까지 데이터 가져와
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
		// latest
		// 실무에서 결제 팀에서 새로운 그룹을 추가했어요
		// 컨슈머 그룹이 추가된 시점부터 메시지를 잘 처리하면 됩니다.
		// 회사가 창립 이후 모든 결제에 대해서 처음부터 다시 한번씩 싹다 진행해야 해요!

		return new DefaultKafkaConsumerFactory<>(props);

	}

	// ConsumerFactory를 만들어줬는데 이를 감지하는 Listener에 등록해주면 됨
	// 값이 들어온 것을 인지하는 친구는 Listener
	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, String> stringConcurrentKafkaListenerContainerFactory() {

		ConcurrentKafkaListenerContainerFactory<String, String> factory =
			new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(stringConsumerFactory());

		return factory;
	}

}