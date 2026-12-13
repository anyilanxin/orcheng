# This Dockerfile illustrates how to bundle your own set of connectors with the connector runtime.

# Step 1. Build the connector runtime base image from this repo
#   ./gradlew :connector:application:runtime:jar
#   docker build -t orcheng-connector-runtime connector/application/runtime

# Step 2. Use the connector runtime as the base image
FROM orcheng-connector-runtime:latest

# Step 3. Add connectors to the /opt/app/ directory of the image.
# This example bundles two out-of-the-box connectors of this tree; build them first and copy
# the jars next to this Dockerfile:
#   ./gradlew :connector:connectors:rest-outbound-connector:jar :connector:connectors:script-outbound-connector:jar
#   cp ../../../../connectors/rest-outbound-connector/build/libs/orcheng-rest-outbound-connector-*.jar .
#   cp ../../../../connectors/script-outbound-connector/build/libs/orcheng-script-outbound-connector-*.jar .
COPY orcheng-rest-outbound-connector-*.jar /opt/app/
COPY orcheng-script-outbound-connector-*.jar /opt/app/
