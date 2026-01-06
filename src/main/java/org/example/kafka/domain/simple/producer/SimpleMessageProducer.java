package org.example.kafka.domain.simple.producer;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import lombok.RequiredArgsConstructor;

/**
 * SimpleMessageProducer 클래스입니다.
 * <p>
 * TODO: 클래스의 역할을 작성하세요.
 * </p>
 *
 * @author 재원
 * @version 1.0
 * @since 2026. 1. 6.
 */
@Service
@RequiredArgsConstructor
public class SimpleMessageProducer {

	// 메시지를 보내주기 위해서는 어디다가 보내줄 것인지 어떤 값을 보내줄 것인지 지정해야 함
	// 어떤 토픽에 보내줄 것인지
	private static final String TOPIC_SIMPLE = "simple-messages";

	// Spring 과 Kafka가 통신하기 위한 KafkaTemplate 불러오기
	private final KafkaTemplate<String, String> stringStringKafkaTemplate;

	public void send(String message) {
		stringStringKafkaTemplate.send(TOPIC_SIMPLE, message);
	}

}