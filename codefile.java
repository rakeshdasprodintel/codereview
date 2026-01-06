override fun run() {
        val consumer = consumerConfiguration.prepareConsumer(consumerGroupId)
        consumer.subscribe(listOf(topicName))
        loggingUtil.info("Thread ${Thread.currentThread().name} started consuming from topic=$topicName, groupId=$consumerGroupId")
        while (true) {
            try {
                val pollIntervalSeconds = cachedProperties.getKafkaConsumerProperties()
                    .getProperty(KafkaConstants.PropertyKeys.POLL_INTERVAL_SECONDS)
                    .toLong()
                val records = consumer.poll(Duration.ofSeconds(pollIntervalSeconds))

                if (records.isEmpty) {
                    loggingUtil.info("No records fetched in this poll cycle")
                    continue
                }

                loggingUtil.info("Polled ${records.count()} records from topic=$topicName")

                if (isActiveRegion()) {
                    for (record in records) {
                        // Generate unique ID for each record
                        val uniqueId = generateUniqueId()
                        processRecord(record, consumer, uniqueId)
                    }
                }
            } catch (ex: Exception) {
                loggingUtil.log(ex)
            }
        }
    }
