BINARY := bin/othello
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS := -s -w -X main.version=$(VERSION)
PLUGINS := s3 sns kafka snowflake

.PHONY: build plugins test test-race test-plugins vet fmt clean run validate

build:
	@mkdir -p bin
	go build -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/othello

plugins:
	@mkdir -p plugins
	@for p in $(PLUGINS); do \
		echo "Building othello-sink-$$p..."; \
		(cd plugins/$$p && go build -ldflags "-s -w" -o ../othello-sink-$$p .); \
	done

test:
	go test -v ./...

test-race:
	go test -race -count=1 ./...

test-plugins:
	@for p in $(PLUGINS); do \
		echo "Testing plugin $$p..."; \
		(cd plugins/$$p && go test -race -count=1 -v ./...); \
	done

vet:
	go vet ./...

fmt:
	gofmt -s -w .

validate: build
	./$(BINARY) validate -c othello.example.yaml

run: build
	./$(BINARY) serve -c othello.example.yaml

clean:
	rm -rf bin/ data/ coverage.out plugins/othello-sink-*
