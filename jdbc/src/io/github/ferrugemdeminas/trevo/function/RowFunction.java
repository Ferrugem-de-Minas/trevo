package io.github.ferrugemdeminas.trevo.function;

/**
 * A function of your own for the queries, which gives one value per row. See [functions] in the README.
 *
 * <p>It needs a constructor without parameters. One object serves every query, from several threads.
 */
public interface RowFunction {
    /**
     * @param arguments each one a Boolean, Long, Double, BigDecimal, String, LocalDate, LocalTime, LocalDateTime, Instant,
     *     byte[] or null
     * @return one of these types, that fits what the configuration says that the function returns, or null
     */
    Object call(Object... arguments) throws Exception;
}
