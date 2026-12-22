package ru.shim.flowManager;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;
import ru.shim.flowManager.kafka.KafkaTopicsProperties;
import ru.shim.flowManager.storage.MinioProperties;

@EnableScheduling
@SpringBootApplication
@EnableConfigurationProperties({MinioProperties.class, KafkaTopicsProperties.class})
public class FlowManagerApplication {

	public static void main(String[] args) {
		SpringApplication.run(FlowManagerApplication.class, args);
	}

}
