package cl.duoc.dsy1107.kafkaadmin.admin;

import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.util.concurrent.ExecutionException;

/**
 * Shared helpers for every call to Kafka's Admin client.
 * Kafka answers with a "future" (a promise of a result): await(...) waits for it and,
 * if Kafka reports an error, turns it into an HTTP error with a clear status code.
 */
public final class KafkaCalls {

    private KafkaCalls() {
    }

    /** Waits until Kafka answers and returns the result. */
    public static <T> T await(KafkaFuture<T> future) {
        try {
            return future.get();
        } catch (ExecutionException e) {
            // Kafka's real error is inside the ExecutionException.
            throw toHttpError(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Interrumpido mientras se espera a Kafka");
        }
    }

    /** Chooses the HTTP status that best describes a Kafka error. */
    private static ResponseStatusException toHttpError(Throwable kafkaError) {
        // Not found
        if (kafkaError instanceof UnknownTopicOrPartitionException) {
            return new ResponseStatusException(HttpStatus.NOT_FOUND, "Topic no encontrado");
        }
        if (kafkaError instanceof GroupIdNotFoundException) {
            return new ResponseStatusException(HttpStatus.NOT_FOUND, "Consumer group no encontrado");
        }
        // Conflicts with the current state
        if (kafkaError instanceof TopicExistsException) {
            return new ResponseStatusException(HttpStatus.CONFLICT, "El topic ya existe");
        }
        if (kafkaError instanceof GroupNotEmptyException || kafkaError instanceof UnknownMemberIdException) {
            return new ResponseStatusException(HttpStatus.CONFLICT,
                    "El group tiene consumidores activos: detenlos primero");
        }
        // The request itself was wrong: invalid name, fewer partitions, more replicas than brokers...
        if (kafkaError instanceof InvalidRequestException
                || kafkaError instanceof InvalidPartitionsException
                || kafkaError instanceof InvalidReplicationFactorException
                || kafkaError instanceof InvalidConfigurationException
                || kafkaError instanceof InvalidTopicException) {
            return new ResponseStatusException(HttpStatus.BAD_REQUEST, kafkaError.getMessage());
        }
        // Temporary problem (timeout, broker briefly unavailable): the client can try again later.
        if (kafkaError instanceof RetriableException) {
            return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Kafka temporalmente no disponible, intente nuevamente");
        }
        // Anything else: Kafka itself had a problem.
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Kafka error: " + kafkaError.getMessage());
    }
}