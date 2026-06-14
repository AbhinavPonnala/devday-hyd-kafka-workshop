#!/usr/bin/env bash

# Simple init script for LocalStack to create an SQS queue named "workshop-queue"
awslocal sqs create-queue --queue-name workshop-queue
