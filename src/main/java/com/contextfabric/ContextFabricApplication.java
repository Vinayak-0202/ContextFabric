package com.contextfabric;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class ContextFabricApplication {

	public static void main(String[] args) {
		SpringApplication.run(ContextFabricApplication.class, args);
	}

}
