package it.polimi.nsds.kafka.eval;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.*;

// Group number: 4
// Group members: Fid, ......

// Number of partitions for inputTopic (min, max): 1, num of topics
// Number of partitions for outputTopic1 (min, max): 1, inf
// Number of partitions for outputTopic2 (min, max): 1, inf

// Number of instances of Consumer1 (and groupId of each instance) (min, max): 1, 1
// Number of instances of Consumer2 (and groupId of each instance) (min, max): 1, num of topics

// Please, specify below any relation between the number of partitions for the topics
// and the number of instances of each Consumer

public class Consumers4 {
    public static void main(String[] args) {
        String serverAddr = "localhost:9092";
        int consumerId = Integer.valueOf(args[0]);
        String groupId = args[1];
        String transactionId = null;
        if (args.length > 2) {
            transactionId = args[2];
        }
        if (consumerId == 1) {
            Consumer1 consumer = new Consumer1(serverAddr, groupId, transactionId);
            consumer.execute();
        } else if (consumerId == 2) {
            Consumer2 consumer = new Consumer2(serverAddr, groupId);
            consumer.execute();
        }
    }

    private static class Consumer1 {
        private final String serverAddr;
        private final String consumerGroupId;
        private final String transactionId;

        private static final String inputTopic = "inputTopic";
        private static final String outputTopic = "outputTopic1";

        public Consumer1(String serverAddr, String consumerGroupId, String transactionId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
            this.transactionId = transactionId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);

            // TODO: add properties if needed

            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            // The consumer does not commit automatically, but within the producer transaction
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(false));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);

            // TODO: add properties if needed

            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());
            producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, String.valueOf(true));
            producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, this.transactionId);

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);

            // TODO: add code if needed

            producer.initTransactions();

            int count = 0;
            int sum = 0;
            String key = "sum";

            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));

                producer.beginTransaction();

                for (final ConsumerRecord<String, Integer> record : records) {
                    // TODO: add code to process records
                    sum += (int) record.value();
                    count += 1;
                    System.out.println("Received: " + record.key() + " " + record.value() + " " + record.partition() + " " + record.offset() + " New sum: " + sum + " New count: " + count);
                    if (count >= 10) {
                        producer.send(new ProducerRecord<>(outputTopic, key, sum));
                        System.out.println("Sent sum " + sum);
                        count = 0;
                        sum = 0;
                    }
                }

                // The producer manually commits the offsets for the consumer within the transaction
                final Map<TopicPartition, OffsetAndMetadata> map = new HashMap<>();
                for (final TopicPartition partition : records.partitions()) {
                    final List<ConsumerRecord<String, Integer>> partitionRecords = records.records(partition);
                    final long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                    map.put(partition, new OffsetAndMetadata(lastOffset + 1));
                }

                producer.sendOffsetsToTransaction(map, consumer.groupMetadata());
                producer.commitTransaction();
            }
        }
    }

    private static class Consumer2 {
        private final String serverAddr;
        private final String consumerGroupId;

        private static final String inputTopic = "inputTopic";
        private static final String outputTopic = "outputTopic2";

        public Consumer2(String serverAddr, String consumerGroupId) {
            this.serverAddr = serverAddr;
            this.consumerGroupId = consumerGroupId;
        }

        public void execute() {
            // Consumer
            final Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, consumerGroupId);

            // TODO: add properties if needed

            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class.getName());

            KafkaConsumer<String, Integer> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(Collections.singletonList(inputTopic));

            // Producer
            final Properties producerProps = new Properties();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);

            // TODO: add properties if needed

            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class.getName());

            final KafkaProducer<String, Integer> producer = new KafkaProducer<>(producerProps);

            // TODO: add code if needed

            Map<String, Integer> countMap = new HashMap<>();
            Map<String, Integer> sumMap = new HashMap<>();

            while (true) {
                final ConsumerRecords<String, Integer> records = consumer.poll(Duration.of(5, ChronoUnit.MINUTES));
                for (final ConsumerRecord<String, Integer> record : records) {
                    // TODO: add code to process records
                    String key = record.key();

                    if (!countMap.containsKey(key)) {
                        countMap.put(key, 1);
                        sumMap.put(key, record.value());
                    }
                    else {
                        countMap.put(key, countMap.get(key) + 1);
                        sumMap.put(key, sumMap.get(key) + record.value());
                    }

                    System.out.println("Received: " + record.key() + " " + record.value() + " " + record.partition() + " " + record.offset() + " New sum: " + sumMap.get(key) + " New count: " + countMap.get(key));
                    if (countMap.get(key) >= 10) {
                        producer.send(new ProducerRecord<>(outputTopic, key, sumMap.get(key)));
                        System.out.println("Sent sum " + sumMap.get(key));
                        countMap.put(key, 0);
                        sumMap.put(key, 0);
                    }
                }
            }
        }
    }
}