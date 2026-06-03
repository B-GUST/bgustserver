FROM rust:1.80-slim
WORKDIR /app
COPY . .
RUN cargo build --release
EXPOSE 3000
CMD ["./target/release/bgustserver"]
