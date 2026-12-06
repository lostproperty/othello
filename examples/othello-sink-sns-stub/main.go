// Example Terraform-style external Othello sink plugin (`othello-sink-sns-stub`).
//
// Build and drop into ./plugins/othello-sink-sns-stub (or ~/.othello/plugins/):
//
//	go build -o ./plugins/othello-sink-sns-stub ./examples/othello-sink-sns-stub
//
// Then in othello.yaml:
//
//	subscribers:
//	  - name: "team-sns"
//	    type: "sns-stub"
//	    options:
//	      topic_arn: "arn:aws:sns:us-east-1:123456789012:ai-telemetry"
//
// Because Othello talks to external plugins over persistent stdin/stdout JSON,
// plugins can be written in Go, TypeScript/Bun, Python, or Rust without recompiling
// Othello and without bloating the core binary with cloud SDKs.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"

	"github.com/lostproperty/othello/pkg/controlapi"
)

type request struct {
	Op         string               `json:"op"`
	Subscriber string               `json:"subscriber,omitempty"`
	Type       string               `json:"type,omitempty"`
	Options    map[string]any       `json:"options,omitempty"`
	Signal     controlapi.Signal    `json:"signal,omitempty"`
	Events     []controlapi.AIEvent `json:"events,omitempty"`
}

type response struct {
	OK       bool   `json:"ok"`
	BytesOut int    `json:"bytes_out,omitempty"`
	Error    string `json:"error,omitempty"`
}

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	enc := json.NewEncoder(os.Stdout)

	var topicARN string

	for sc.Scan() {
		var req request
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			_ = enc.Encode(response{OK: false, Error: err.Error()})
			continue
		}

		switch req.Op {
		case "init":
			if v, ok := req.Options["topic_arn"].(string); ok {
				topicARN = v
			}
			if topicARN == "" {
				_ = enc.Encode(response{OK: false, Error: "options.topic_arn is required"})
				continue
			}
			fmt.Fprintf(os.Stderr, "[othello-sink-sns-stub] initialized for subscriber=%s topic=%s\n", req.Subscriber, topicARN)
			_ = enc.Encode(response{OK: true})

		case "export":
			payload, _ := json.Marshal(req.Events)
			// Replace this line with aws-sdk-go-v2 sns.Publish(...) in your real plugin!
			fmt.Fprintf(os.Stderr, "[othello-sink-sns-stub] publish %d events (%d bytes) to %s\n", len(req.Events), len(payload), topicARN)
			_ = enc.Encode(response{OK: true, BytesOut: len(payload)})

		case "close":
			_ = enc.Encode(response{OK: true})
			return

		default:
			_ = enc.Encode(response{OK: false, Error: "unknown op: " + req.Op})
		}
	}
}
