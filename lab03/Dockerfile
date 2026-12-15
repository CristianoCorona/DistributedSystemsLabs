# --- Stage 1: compile ---
FROM golang:1.27.4 AS build

WORKDIR /app

COPY . .

# CGO_ENABLED=0 produces a statically linked binary.
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/chord_client ./cmd/chord_client

# --- Stage 2: run --- Smaller stage
FROM alpine:3.24.4
WORKDIR /app
COPY --from=build /app/chord_client .

ENV CHORD_ARGS=""
ENV TEST=0

CMD ["sh", "-c", "./chord_client ${CHORD_ARGS}"] 