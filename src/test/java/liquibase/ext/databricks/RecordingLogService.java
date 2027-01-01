package liquibase.ext.databricks;

import liquibase.logging.LogMessageFilter;
import liquibase.logging.LogService;
import liquibase.logging.Logger;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.logging.Level;

/**
 * LogService/Logger pair that records everything Liquibase logs through
 * {@code Scope.getCurrentScope().getLog(...)}.  Use it with
 * {@code Scope.child(Scope.Attr.logService, recording, () -> ...)}.
 */
public class RecordingLogService implements LogService {

    private final List<String> messages = Collections.synchronizedList(new ArrayList<>());
    private final Logger logger;

    public RecordingLogService() {
        this.logger = (Logger) Proxy.newProxyInstance(
                Logger.class.getClassLoader(),
                new Class[]{Logger.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "info":
                        case "warning":
                        case "severe":
                        case "config":
                        case "fine":
                        case "debug":
                            if (args != null && args.length > 0) {
                                messages.add(String.valueOf(args[0]));
                            }
                            return null;
                        case "log":
                            if (args != null && args.length > 1) {
                                Object level = args[0];
                                String message = String.valueOf(args[1]);
                                messages.add((level instanceof Level ? level + ": " : "") + message);
                            }
                            return null;
                        case "close":
                            return null;
                        case "equals":
                            return proxy == args[0];
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "toString":
                            return "RecordingLogger";
                        default:
                            return defaultValue(method.getReturnType());
                    }
                });
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == char.class) {
            return '\0';
        }
        if (type == float.class) {
            return 0f;
        }
        if (type == double.class) {
            return 0d;
        }
        return null;
    }

    public List<String> getMessages() {
        return new ArrayList<>(messages);
    }

    public boolean contains(String fragment) {
        return messages.stream().anyMatch(m -> m.contains(fragment));
    }

    public void clear() {
        messages.clear();
    }

    @Override
    public int getPriority() {
        return Integer.MAX_VALUE;
    }

    @Override
    public Logger getLog(Class clazz) {
        return logger;
    }

    @Override
    public void close() {
    }

    @Override
    public LogMessageFilter getFilter() {
        return null;
    }

    @Override
    public void setFilter(LogMessageFilter filter) {
    }
}
