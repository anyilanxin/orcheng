# Inbound File Watch Connector

!!! Work in progress !!!

A starting point to build a Start and Intermediate Inbound File Watch Connector. Monitor directories for file creation, modification, or deletion and start process instances or catch intermediate events. Feedback and PRs are welcome! In the Connector you'll need to provide the event to be monitored (create, modify, delete), the directory to be monitored, and the long polling interval in seconds.

There are three outputs and can be accessed from the ```event``` object:
```event.monitoredEvent```,
```event.directory```,
```event.fileName```


![Example](./img/sample.png)

For intermediate catch events you need to set a correlation key in the process using a variable and send the correlation key in the payload as part of the incoming message

## Build

You can package the Connector by running the following command:

```bash
./gradlew :connector:connectors:file-watch-inbound-connector:jar
```

This produces a thin JAR; the runtime (and the SDK it provides) comes from the connector
runtime that executes the Connector.

### Shading dependencies

Common dependencies (e.g. `jackson`) can be shaded and relocated inside the connector jar
to avoid classpath conflicts when several connectors share one runtime — the
[bundle application](../../application/bundle) resolves such conflicts via Gradle when you
prefer the build-managed approach.

## API

### Connector Properties

This Connector can be configured with the following properties:

| Name                                                     | Description                                    | Example                           |
|----------------------------------------------------------|------------------------------------------------|-----------------------------------|
| Event to monitor                                         | File event to monitor - Create, Modify, Delete | `Create`                          |
| Directory to monitor                                     | Directory in which to monitor events           | `/folderToMonitor`                |
| Polling interval                                         | Long polling interval in seconds               | `60`                              |
| Correlation key (process) - for intermediate catch event | Process variable to correlate incoming message | `processCorrelationKey`           |
| Correlation key (payload) - for intermediate catch event | Correlation key in incoming message            | `event.fileName`                  |
| Activation condition      - for intermediate catch event | Condition under which the Connector triggers   | `event.fileName = 'someFileName'` |


### Output

This Connector produces the following output:

```json
{
  "event": {
    "monitoredEvent": "ENTRY_CREATE",
    "directory": "/folderToMonitor",
    "fileName": "someFileName"
  }
}
```

## Test locally

Run unit tests

```bash
./gradlew :connector:connectors:file-watch-inbound-connector:build
```

### Test with local runtime

Use the [runtime application](../../application/runtime) to run your function as a local Java application.

In your IDE you can also simply navigate to the `LocalContainerRuntime` class in test scope and run it via your IDE.
If necessary, you can adjust `application.properties` in test scope.

## Element Template

The element templates can be found in the element-templates directory.
