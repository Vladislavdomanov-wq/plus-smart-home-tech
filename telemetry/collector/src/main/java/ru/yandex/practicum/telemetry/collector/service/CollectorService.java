package ru.yandex.practicum.telemetry.collector.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;

@Service
@RequiredArgsConstructor
@Slf4j
public class CollectorService {

    private final KafkaTemplate<String, SpecificRecord> kafkaTemplate;
    private final EventMapper eventMapper;

    @Value("${collector.kafka.topics.sensors:telemetry.sensors.v1}")
    private String sensorsTopic;

    @Value("${collector.kafka.topics.hubs:telemetry.hubs.v1}")
    private String hubsTopic;

    public void collectSensorEvent(SensorEvent event) {
        SensorEventAvro avro = eventMapper.toAvro(event);
        send(sensorsTopic, event.getHubId(), avro);
    }

    public void collectHubEvent(HubEvent event) {
        HubEventAvro avro = eventMapper.toAvro(event);
        send(hubsTopic, event.getHubId(), avro);
    }

    private void send(String topic, String key, SpecificRecord record) {
        kafkaTemplate.send(topic, key, record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Не удалось отправить сообщение в топик {}", topic, ex);
            } else {
                log.debug("Сообщение отправлено в топик {} partition={} offset={}",
                        topic,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
