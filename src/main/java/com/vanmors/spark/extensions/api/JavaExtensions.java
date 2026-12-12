package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.SparkSessionExtensions;
import org.apache.spark.sql.SparkSessionExtensionsProvider;
import scala.runtime.BoxedUnit;

/**
 * Базовый класс расширений, которые подключаются через {@code spark.sql.extensions=<class name>}
 * (несколько - через запятую). Spark создаёт экземпляр конструктором без аргументов
 * и вызывает его один раз на каждое состояние сессии. Благодаря {@link SparkSessionExtensionsProvider}
 * класс можно подключить и через {@code META-INF/services/org.apache.spark.sql.SparkSessionExtensionsProvider}.
 */
public abstract class JavaExtensions implements SparkSessionExtensionsProvider {

    protected abstract void register(ExtensionRegistry registry);

    @Override
    public final BoxedUnit apply(SparkSessionExtensions extensions) {
        register(new ExtensionRegistry(extensions));
        return BoxedUnit.UNIT;
    }
}
