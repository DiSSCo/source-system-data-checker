package eu.dissco.sourcesystemdatachecker.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Set;

import static eu.dissco.sourcesystemdatachecker.TestUtils.MAPPER;
import static eu.dissco.sourcesystemdatachecker.TestUtils.givenDigitalSpecimenEvent;
import static org.mockito.BDDMockito.then;

@ExtendWith(MockitoExtension.class)
class RabbitMqConsumerServiceTest {

	private RabbitMqConsumerService consumerService;

	@Mock
	private SourceSystemDataCheckerService service;

	@BeforeEach
	void setup() {
		consumerService = new RabbitMqConsumerService(MAPPER, service);
	}

	@Test
	void testHandleMessages() {
		// Given
		var message = MAPPER.writeValueAsString(givenDigitalSpecimenEvent());

		// When
		consumerService.getMessages(List.of(message));

		// Then
		then(service).should().handleMessages(Set.of(givenDigitalSpecimenEvent()));
	}

}
