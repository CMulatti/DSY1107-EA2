package cl.duoc.dsy1107.notificaciones.exception;

// Permanent error: the message is malformed, retrying will never fix it.
public class InvalidMetricsException extends RuntimeException {
    public InvalidMetricsException(String message) {
        super(message);
    }
}