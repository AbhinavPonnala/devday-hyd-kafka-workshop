package com.example.kafka_workshop

import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.DltHandler
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.annotation.RetryableTopic
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy
import org.springframework.kafka.support.KafkaHeaders
import org.springframework.messaging.handler.annotation.Header
import org.springframework.kafka.annotation.BackOff
import org.springframework.stereotype.Component

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue

@Component
class LabelKafkaListener(
    private val externalService: ExternalService
) {
    private val logger = LoggerFactory.getLogger(LabelKafkaListener::class.java)
    private val objectMapper = jacksonObjectMapper()

    @RetryableTopic(
        attempts = "4",
        backOff = BackOff(delay = 1000, multiplier = 2.0, maxDelay = 10000), // Exponential backoff
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE 
    )
    @KafkaListener(topics = ["label-generation-topic"], groupId = "label-generation-group")
    fun listen(
        payload: String,
        @Header(KafkaHeaders.RECEIVED_TOPIC) topic: String
    ) {
        val request = objectMapper.readValue<LabelRequest>(payload)
        logger.info("Received request for ID: ${request.id} from topic: $topic")
        
        externalService.callCarrierApi(request.id)
        
        println("Label Generated Successul")
    }

    @DltHandler
    fun processDlt(
        payload: String,
        @Header(KafkaHeaders.RECEIVED_TOPIC) topic: String
    ) {
        val request = try { objectMapper.readValue<LabelRequest>(payload) } catch (e: Exception) { null }
        logger.error("All retries exhausted for ID: ${request?.id ?: payload}. Moved to DLT: $topic")
    }
}
