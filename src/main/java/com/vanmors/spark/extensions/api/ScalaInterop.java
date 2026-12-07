package com.vanmors.spark.extensions.api;

import scala.Function1;
import scala.Option;
import scala.PartialFunction;
import scala.collection.immutable.Seq;
import scala.jdk.javaapi.CollectionConverters;
import scala.runtime.AbstractPartialFunction;

import java.util.List;
import java.util.function.Function;

/**
 * Conversions between Java and the Scala types used by the Catalyst API.
 */
public final class ScalaInterop {
    private ScalaInterop() {
    }

    /**
     * Wraps a Java function into a Scala {@link PartialFunction}, the argument type of all Catalyst
     * {@code transform*} methods. The function returns {@code null} where the partial function is not
     * defined, i.e. the node must be left unchanged.
     */
    public static <T> PartialFunction<T, T> partial(Function<? super T, ? extends T> rewrite) {
        return new AbstractPartialFunction<>() {
            @Override
            public boolean isDefinedAt(T node) {
                return rewrite.apply(node) != null;
            }

            // Catalyst calls applyOrElse(node, identity), so the rewrite runs once per node
            @Override
            public <A1 extends T, B1> B1 applyOrElse(A1 node, Function1<A1, B1> fallback) {
                T rewritten = rewrite.apply(node);
                @SuppressWarnings("unchecked")
                B1 result = rewritten != null ? (B1) rewritten : fallback.apply(node);
                return result;
            }
        };
    }

    public static <T> List<T> toJava(scala.collection.Seq<T> seq) {
        return CollectionConverters.asJava(seq);
    }

    public static <T> Seq<T> toScala(List<T> list) {
        return CollectionConverters.asScala(list).toList();
    }

    public static <T> Option<T> some(T value) {
        return Option.apply(value);
    }

    public static <T> Option<T> none() {
        return Option.empty();
    }
}
