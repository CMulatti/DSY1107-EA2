package cl.duoc.dsy1107.ae1;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

// Uses an in-memory H2 database so the test does not depend on the cloud RDS.
@SpringBootTest(properties = {
		"spring.datasource.url=jdbc:h2:mem:testdb",
		"spring.datasource.username=sa",
		"spring.datasource.password="
})
class Ae1ApplicationTests {

	@Test
	void contextLoads() {
	}

}