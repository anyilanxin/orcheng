# Connectors Bundle Example

This module is an example of bundling a custom set of connectors with the Connector Runtime.

The bundle builds on the runtime application base image of this repo
(`connector/application/runtime/`) — a pre-packaged runtime without any connectors.
The [Dockerfile](Dockerfile) in this directory shows how to layer out-of-the-box connector
jars on top of it.

## Run the bundle

Follow the build steps in the [Dockerfile](Dockerfile) (build the base image, build the
connector jars, copy them next to this file), then:

```shell
docker run --rm -it $(docker build -q .)
```
This will run a container built from the Dockerfile in this directory.

## Modify the bundle

Add your custom connectors to the bundle in the same way — copy their jars into the image.

> :warning: As all connectors share a single classpath, it can happen that
> different versions of the same dependency are available which can lead to
> conflicts. To prevent this, common dependencies like `jackson` can be shaded
> and relocated inside the connector jar.

Please refer to the [runtime application README](../README.md) for the base image details
and to the [`bundle` application](../../bundle) for the build-managed alternative that
resolves dependency conflicts via Gradle.

## Prefer the build-managed bundle

If you control the build, prefer depending on the runtime plus the connectors you want
(see [Building Connector runtime bundles](../../../runtime/README.md#building-connector-runtime-bundles))
— the build tool then resolves dependency conflicts for you, which also removes the need
for shading.
