FROM rust:slim AS build

RUN mkdir -p /build/lonewolf
WORKDIR /build/lonewolf

COPY . /build/lonewolf

RUN mkdir /build/bin
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/lonewolf/target \
        cargo build --release --locked -p lonewolf -p lonewolfctl && \
        cp /build/lonewolf/target/release/lonewolf /build/bin/ && \
        cp /build/lonewolf/target/release/lonewolfctl /build/bin/

FROM debian:stable-slim AS release

RUN mkdir /app
WORKDIR /app

COPY --from=build /build/bin/lonewolf /app/
COPY --from=build /build/bin/lonewolfctl /app/

ENV UID=1000
ENV GID=1000
RUN groupadd --gid ${GID} app && \
    useradd -M -N -g app --uid ${UID} --shell /bin/sh app
# Create and chown before mounting volumes to keep ownership
RUN mkdir /app/data /app/run /app/certs
RUN chown -R app:app /app
USER app

VOLUME /app/data
VOLUME /app/run
VOLUME /app/certs

EXPOSE 5280
EXPOSE 5222
EXPOSE 5269

CMD ./lonewolf --config ./lonewolf.toml

