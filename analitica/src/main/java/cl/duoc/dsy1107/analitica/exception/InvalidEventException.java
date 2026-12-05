package cl.duoc.dsy1107.analitica.exception;

/** The event is wrong in a way that retrying cannot fix (missing id, bad dates, unknown type). */
public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String message) {
        super(message);
    }
}