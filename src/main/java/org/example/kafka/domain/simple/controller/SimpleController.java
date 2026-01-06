package org.example.kafka.domain.simple.controller;

import org.example.kafka.domain.simple.model.request.SimpleSendRequest;
import org.example.kafka.domain.simple.producer.SimpleMessageProducer;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import lombok.RequiredArgsConstructor;

/**
 * SimpleController 클래스입니다.
 * <p>
 * TODO: 클래스의 역할을 작성하세요.
 * </p>
 *
 * @author 재원
 * @version 1.0
 * @since 2026. 1. 6.
 */
@RestController
@RequestMapping("/api/simple")
@RequiredArgsConstructor
public class SimpleController {

	private final SimpleMessageProducer simpleMessageProducer;

	@PostMapping
	public ResponseEntity<Void> sendSimpleMessage(@RequestBody SimpleSendRequest request) {
		simpleMessageProducer.send(request.getMessage());
		return ResponseEntity.status(HttpStatus.CREATED).build();
	}

}