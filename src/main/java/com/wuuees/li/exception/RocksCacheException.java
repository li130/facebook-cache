package com.wuuees.li.exception;

public class RocksCacheException extends RuntimeException {

    public RocksCacheException(String message) {
        super(message);
    }

    public RocksCacheException(String message, Throwable cause) {
        super(message, cause);
    }

    public RocksCacheException(Throwable cause) {
        super(cause);
    }
}
