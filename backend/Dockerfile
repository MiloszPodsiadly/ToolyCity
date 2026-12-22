ARG JAVA_BUILDER_IMAGE
ARG JAVA_RUNTIME_IMAGE

FROM ${JAVA_BUILDER_IMAGE} AS builder

WORKDIR /workspace
ADD https://github.com/sbt/sbt/releases/download/v2.1.2/sbt-2.1.2.zip /tmp/sbt-2.1.2.zip
RUN echo "ad8d44e40964bffe16712cc46c9c05abbddf7b4f2603a59da2a90ecb8bf93f60  /tmp/sbt-2.1.2.zip" | sha256sum -c - \
    && mkdir -p /opt/sbt \
    && cd /opt/sbt \
    && jar xf /tmp/sbt-2.1.2.zip \
    && rm /tmp/sbt-2.1.2.zip

COPY backend/project ./project
COPY backend/build.sbt ./build.sbt
COPY backend/.jvmopts .jvmopts
RUN java @.jvmopts -Dsbt.supershell=false -jar /opt/sbt/sbt/bin/sbt-launch.jar "Runtime / dependencyClasspath"

COPY backend/src ./src
COPY backend/modules ./modules
RUN java @.jvmopts -Dsbt.supershell=false -jar /opt/sbt/sbt/bin/sbt-launch.jar runtimeDistribution

FROM ${JAVA_RUNTIME_IMAGE} AS runtime

WORKDIR /opt/toolycity
COPY --from=builder /workspace/target/runtime /opt/toolycity
ENV TOOLYCITY_HTTP_HOST=0.0.0.0
USER 10001:10001
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 CMD ["java", "-cp", "/opt/toolycity/lib/*", "toolycity.HealthProbe"]
ENTRYPOINT ["java", "-XX:InitialRAMPercentage=25.0", "-XX:MaxRAMPercentage=75.0", "-cp", "/opt/toolycity/lib/*", "toolycity.Main"]
