package de.bwaldvogel.mongo.backend;


import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.util.Collections;
import java.util.Iterator;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;


/**
 * An extension of {@code Iterator} that implements {@code Closeable} which allows a {@link Graph} implementation
 * that hold open resources to provide the user the option to release those resources.
 *
 * @author Stephen Mallette (http://stephen.genoprime.com)
 */
public interface CloseableIterator<T> extends Iterator<T>, Closeable {

    @Override
    default void close() {
        // do nothing by default
    }

    default Iterable<T> toIterable() {
        return () -> this;
    }

    default Spliterator<T> toSpliterators(){
        return Spliterators.spliteratorUnknownSize(this,Spliterator.ORDERED | Spliterator.NONNULL);
    }

    /**
     * @author Marko A. Rodriguez (http://markorodriguez.com)
     */
    public static final class EmptyCloseableIterator<S> implements CloseableIterator<S>, Serializable {
        private static final long serialVersionUID = 1L;
        private static final EmptyCloseableIterator INSTANCE = new EmptyCloseableIterator<>();

        private EmptyCloseableIterator() {
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public S next() {
            throw new java.util.NoSuchElementException();
        }

        public static <S> CloseableIterator<S> instance() {
            return INSTANCE;
        }
    }

    public static final class SingletonCloseableIterator<S> implements CloseableIterator<S>, Serializable {
        private static final long serialVersionUID = 1L;
        private S value;
        private boolean hasNext = true;

        public SingletonCloseableIterator(S item) {
            this.value = item;
        }

        @Override
        public boolean hasNext() {
            return hasNext && value!=null;
        }

        @Override
        public S next() {
            if(hasNext) {
                hasNext = false;
                return value;
            }
            return null;
        }

        public void close() {
            if(value instanceof AutoCloseable) {
                try {
                    ((AutoCloseable)value).close();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
            value = null;
        }
    }

    /**
     * A default implementation of {@link CloseableIterator} that simply wraps an existing {@code Iterator}. This
     * implementation has a "do nothing" implementation of {@link #close()}.
     *
     * @author Stephen Mallette (http://stephen.genoprime.com)
     */
    public static class DefaultCloseableIterator<T> implements CloseableIterator<T> {
        protected Iterator<T> iterator;

        public DefaultCloseableIterator(final Iterator<T> iterator) {
            this.iterator = iterator;
        }

        @Override
        public boolean hasNext() {
            return iterator.hasNext();
        }

        @Override
        public T next() {
            return iterator.next();
        }

        @Override
        public void close() {
            CloseableIterator.closeIterator(iterator);
        }
    }

    public static class StreamCloseableIterator<T> implements CloseableIterator<T> {
        protected Iterator<T> iterator;
        protected Stream<T> stream;

        public StreamCloseableIterator(final Stream<T> stream) {
            this.stream = stream;
            this.iterator = stream.iterator();
        }

        @Override
        public boolean hasNext() {
            return iterator.hasNext();
        }

        @Override
        public T next() {
            return iterator.next();
        }

        @Override
        public void close() {
            stream.close();
        }
    }

    /**
     * Wraps an existing {@code Iterator} in a {@code CloseableIterator}. If the {@code Iterator} is already of that
     * type then it will simply be returned as-is.
     */
    static <T> CloseableIterator<T> of(final Iterator<T> iterator) {
        if (iterator instanceof CloseableIterator)
            return (CloseableIterator<T>) iterator;

        return new DefaultCloseableIterator<T>(iterator);
    }



    static <T> void closeIterator(final Iterator<T> iterator) {
        if (iterator instanceof AutoCloseable) {
            try {
                ((AutoCloseable) iterator).close();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    /**
     * Wraps an existing {@code Iterator} in a {@code CloseableIterator}. If the {@code Iterator} is already of that
     * type then it will simply be returned as-is.
     */
    static <T> CloseableIterator<T> of(final Stream<T> stream) {
        return new StreamCloseableIterator<T>(stream);
    }

    static <T> CloseableIterator<T> empty() {
        return EmptyCloseableIterator.instance();
    }

    static <T> CloseableIterator<T> singleton(T item) {
        return new SingletonCloseableIterator(item);
    }

}
