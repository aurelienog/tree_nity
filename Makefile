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

test-e2e:
	go test -v -race -count=1 ./tests/...

.PHONY: all server client clean re test test-e2e