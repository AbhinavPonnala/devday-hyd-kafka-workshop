package com.example.kafka_workshop

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service

@Service
class ExternalService {
    private val logger = LoggerFactory.getLogger(ExternalService::class.java)

    fun callCarrierApi(id: Int) {
        logger.info("Calling external carrier API for ID: $id")
        
        if (true) { 
            logger.error("External API call failed for ID: $id")
            throw RuntimeException("External service unavailable or returned error")
        }
    }
}
