package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.SparkSessionExtensions;
import org.apache.spark.sql.SparkSessionExtensionsProvider;
import scala.runtime.BoxedUnit;

/**
 * Base class for extensions registered via {@code spark.sql.extensions=<class name>}
 * (comma-separated for several). Spark instantiates the class with its no-arg constructor
 * and calls it once per session state. Implementing {@link SparkSessionExtensionsProvider} also
 * allows registration via {@code META-INF/services/org.apache.spark.sql.SparkSessionExtensionsProvider}.
 */
public abstract class JavaExtensions implements SparkSessionExtensionsProvider {

    protected abstract void register(ExtensionRegistry registry);

    @Override
    public final BoxedUnit apply(SparkSessionExtensions extensions) {
        register(new ExtensionRegistry(extensions));
        return BoxedUnit.UNIT;
    }
}
