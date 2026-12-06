package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sns"
)

type mockPub struct {
	inputs []*sns.PublishInput
}

func (m *mockPub) Publish(_ context.Context, in *sns.PublishInput) error {
	m.inputs = append(m.inputs, in)
	return nil
}

func TestSNSSink_PerEventMessageAttributesAndFIFO(t *testing.T) {
	mp := &mockPub{}
	sink, err := newSNSSink(context.Background(), map[string]any{
		"topic_arn": "arn:aws:sns:us-west-2:123456789012:ai-events.fifo",
	}, mp)
	if err != nil {
		t.Fatalf("newSNSSink failed: %v", err)
	}

	ev := json.RawMessage(`{"source":"claude_code","event_type":"mcp_call","mcp_server":"github","tool_name":"create_pr","session_id":"sess-9"}`)
	n, err := sink.export(context.Background(), "logs", []json.RawMessage{ev})
	if err != nil || n == 0 {
		t.Fatalf("export failed: n=%d err=%v", n, err)
	}
	if len(mp.inputs) != 1 {
		t.Fatalf("expected 1 SNS publish, got %d", len(mp.inputs))
	}
	in := mp.inputs[0]
	if *in.MessageAttributes["ai.mcp.server"].StringValue != "github" {
		t.Fatalf("expected ai.mcp.server=github attribute, got %+v", in.MessageAttributes)
	}
	if *in.MessageGroupId != "sess-9" {
		t.Fatalf("expected FIFO MessageGroupId=sess-9, got %q", *in.MessageGroupId)
	}
}
