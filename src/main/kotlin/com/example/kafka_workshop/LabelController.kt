package com.example.kafka_workshop

import org.springframework.kafka.core.KafkaTemplate
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RestController

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper

@RestController
class LabelController(
    private val kafkaTemplate: KafkaTemplate<String, String>
) {
    private val objectMapper = jacksonObjectMapper()

    @PostMapping("/label")
    fun generateLabel(@RequestBody request: LabelRequest): String {
        val payload = objectMapper.writeValueAsString(request)
        kafkaTemplate.send("label-generation-topic", payload)
        return "Return is successful"
    }
}
