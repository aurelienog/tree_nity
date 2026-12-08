# ============================================================================
# Main Rules
# ============================================================================

all: server client

server:
	go build -o server ./cmd/server

client:
	go build -o client ./cmd/client

clean:
	rm -f server client

re: clean all

test:
	go test -v -race ./...

.PHONY: all server client clean re test