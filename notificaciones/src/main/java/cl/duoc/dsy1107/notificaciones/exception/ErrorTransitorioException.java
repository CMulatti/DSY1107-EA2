package cl.duoc.dsy1107.notificaciones.exception;

/** A temporary failure (for example, the mail service is down): worth trying again. */
public class ErrorTransitorioException extends RuntimeException {
    public ErrorTransitorioException(String mensaje) {
        super(mensaje);
    }
}