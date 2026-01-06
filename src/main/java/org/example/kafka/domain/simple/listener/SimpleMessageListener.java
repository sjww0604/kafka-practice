package org.example.kafka.domain.simple.listener;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * SimpleMessageListener 클래스입니다.
 * <p>
 * TODO: 클래스의 역할을 작성하세요.
 * </p>
 *
 * @author 재원
 * @version 1.0
 * @since 2026. 1. 6.
 */
@Component
@Slf4j
public class SimpleMessageListener {

	private final ConcurrentKafkaListenerContainerFactory<String, String> stringConcurrentKafkaListenerContainerFactory;

	public SimpleMessageListener(
		ConcurrentKafkaListenerContainerFactory<String, String> stringConcurrentKafkaListenerContainerFactory) {
		this.stringConcurrentKafkaListenerContainerFactory = stringConcurrentKafkaListenerContainerFactory;
	}

	@KafkaListener(
		topics = "simple-messages",
		groupId = "simple-string-group3",
		containerFactory = "stringConcurrentKafkaListenerContainerFactory"
	)
	public void consumeV1(String message) {
		log.info("받은 메시지 : {} ", message);
	}

	@KafkaListener(
		topics = "simple-messages",
		groupId = "simple-string-group3",
		containerFactory = "stringConcurrentKafkaListenerContainerFactory"
	)
	public void consumeV2(String message) {
		log.info("받은 메시지 : {} ", message);
	}

	@KafkaListener(
		topics = "simple-messages",
		groupId = "simple-string-group3",
		containerFactory = "stringConcurrentKafkaListenerContainerFactory"
	)
	public void consumeV3(String message) {
		log.info("받은 메시지 : {} ", message);
	}

	// simple-string-group이라는 Consumer Group에 1개의 Consumer가 붙어 있는 상황입니다.
	// simple-messages에는 3개의 파티션이 있고
	// 1개의 컨슈머에서 3개의 파티션을 담당하고 있는 구조입니다.

	// 1개의 컨슈머가 아니라 3개까지 컨슈머를 늘려볼 예정입니다.
	// 1개의 컨슈머가 1개의 파티션을 담당하는 구조로 변경될 것이다!

	// 컨슈머 그룹이 소속된 컨슈머들을 분배해준다!


}